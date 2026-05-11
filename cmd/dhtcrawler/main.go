// Command dhtcrawler is the main entry point. It runs three subsystems
// concurrently:
//
//  1. DHT crawler  - listens on UDP, harvests infohashes
//  2. Metadata fetcher worker pool - downloads .torrent info dicts via BEP-9
//  3. HTTP server - search/browse UI
//
// Use -h to see flags; sensible defaults work for local use.
package main

import (
	"context"
	"crypto/sha1"
	"errors"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/botsgalaxy/go-dhtcrawler/internal/bencode"
	"github.com/botsgalaxy/go-dhtcrawler/internal/config"
	"github.com/botsgalaxy/go-dhtcrawler/internal/dht"
	"github.com/botsgalaxy/go-dhtcrawler/internal/metadata"
	"github.com/botsgalaxy/go-dhtcrawler/internal/store"
	"github.com/botsgalaxy/go-dhtcrawler/internal/web"
)

func main() {
	cfg, err := config.LoadFromFlags()
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	st, err := store.Open(cfg.DBPath)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer st.Close()
	log.Printf("db: %s", cfg.DBPath)

	if cfg.TorrentDir != "" {
		if err := os.MkdirAll(cfg.TorrentDir, 0o755); err != nil {
			log.Fatalf("mkdir torrent dir: %v", err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Sample channel: DHT publishes here, the hash-batcher consumes.
	samples := make(chan dht.Sample, 1024)

	dhtCfg := dht.DefaultConfig()
	dhtCfg.ListenAddr = cfg.DHTListenAddr
	dhtCfg.MaxQueueSize = cfg.DHTQueueSize
	dhtCfg.FindNodeRate = cfg.DHTFindNodeRate
	cr, err := dht.New(dhtCfg, samples)
	if err != nil {
		log.Fatalf("dht: %v", err)
	}
	log.Printf("dht: listening on %s with id %s", cfg.DHTListenAddr, cr.SelfID().Hex())

	// peerSeen maps infohash -> peer addresses we've recently seen for
	// it. Used as fetch hints. Bounded; oldest entries get dropped.
	ph := newPeerHints(50000)

	webSrv, err := web.NewServer(st)
	if err != nil {
		log.Fatalf("web: %v", err)
	}

	var wg sync.WaitGroup

	// DHT crawler
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := cr.Run(ctx); err != nil {
			log.Printf("dht: %v", err)
		}
	}()

	// DHT stats logger
	go cr.LogStats(ctx, 30*time.Second)

	// Sample consumer: writes to DB in batches, records peer hints.
	wg.Add(1)
	go func() {
		defer wg.Done()
		runSampleConsumer(ctx, st, ph, samples)
	}()

	// Metadata workers
	for i := 0; i < cfg.MetaWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runMetaWorker(ctx, cfg, st, ph)
		}()
	}

	// HTTP frontend
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := webSrv.Run(ctx, cfg.HTTPListenAddr); err != nil {
			log.Printf("http: %v", err)
		}
	}()

	// Block until SIGINT/SIGTERM.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Println("shutdown: signal received")
	cancel()

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		log.Println("shutdown: timed out waiting for workers")
	}
	log.Println("bye")
}

// runSampleConsumer drains the sample channel, batching infohash inserts
// into transactions of up to 200 hashes each (or 5s).
func runSampleConsumer(ctx context.Context, st *store.Store, ph *peerHints, samples <-chan dht.Sample) {
	const batchMax = 200
	const flushEvery = 5 * time.Second

	batch := make([]string, 0, batchMax)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := st.SeenHashBatch(ctx, batch); err != nil {
			log.Printf("seenhashbatch: %v", err)
		}
		batch = batch[:0]
	}
	t := time.NewTicker(flushEvery)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			flush()
			return
		case s := <-samples:
			hex := s.InfoHash.Hex()
			batch = append(batch, hex)
			// Record peer hint for the metadata fetcher.
			if s.PeerAddr != nil {
				ph.add(hex, s.PeerAddr)
			}
			if len(batch) >= batchMax {
				flush()
			}
		case <-t.C:
			flush()
		}
	}
}

// runMetaWorker pulls pending infohashes and fetches their metadata.
func runMetaWorker(ctx context.Context, cfg config.Config, st *store.Store, ph *peerHints) {
	myPeerID := metadata.RandomPeerID()
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		// Get a small batch; we process them sequentially in this worker.
		// Many workers run in parallel.
		hashes, err := st.PendingHashes(ctx, 20, time.Duration(cfg.MetaRetryHours)*time.Hour)
		if err != nil {
			log.Printf("pending: %v", err)
			time.Sleep(5 * time.Second)
			continue
		}
		if len(hashes) == 0 {
			time.Sleep(3 * time.Second)
			continue
		}
		for _, h := range hashes {
			select {
			case <-ctx.Done():
				return
			default:
			}
			tryFetch(ctx, cfg, st, ph, myPeerID, h)
		}
	}
}

// tryFetch attempts to fetch metadata for one hash from peer hints.
func tryFetch(ctx context.Context, cfg config.Config, st *store.Store, ph *peerHints, peerID [20]byte, infohashHex string) {
	id, ok := dht.IDFromHex(infohashHex)
	if !ok {
		return
	}
	var hash [20]byte
	copy(hash[:], id[:])

	if err := st.MarkTry(ctx, infohashHex); err != nil {
		log.Printf("marktry: %v", err)
		return
	}

	peers := ph.get(infohashHex)
	if len(peers) == 0 {
		// No hint; can't fetch. Will be retried later when (if) we
		// observe the same hash from a peer.
		return
	}

	// Convert UDP addrs (DHT source) to TCP addrs (peer wire protocol
	// usually runs on the same port).
	tcpPeers := make([]*net.TCPAddr, 0, len(peers))
	for _, p := range peers {
		tcpPeers = append(tcpPeers, &net.TCPAddr{IP: p.IP, Port: p.Port})
	}

	fetchCtx, cancel := context.WithTimeout(ctx,
		time.Duration(cfg.MetaTimeoutSecs)*time.Second*time.Duration(len(tcpPeers)))
	defer cancel()

	res, err := metadata.FetchAny(fetchCtx, tcpPeers, hash, peerID)
	if err != nil {
		// Mark permanently failed if we've tried too many times
		_ = st.MarkFailed(ctx, infohashHex, cfg.MetaMaxTries)
		return
	}

	// Verify (FetchAny already checks SHA1, but be paranoid)
	if sha1.Sum(res.Info) != hash {
		log.Printf("meta: sha1 mismatch for %s", infohashHex)
		return
	}

	name, length, files, err := metadata.ParseInfo(res.Info)
	if err != nil {
		log.Printf("meta: parse %s: %v", infohashHex, err)
		return
	}
	if name == "" {
		return
	}

	storeFiles := make([]store.File, len(files))
	for i, f := range files {
		storeFiles[i] = store.File{Path: f.Path, Length: f.Length}
	}

	t := &store.Torrent{
		InfoHash:  infohashHex,
		Name:      name,
		Length:    length,
		FileCount: max(1, len(files)),
		CreatedAt: time.Now().Unix(),
		Files:     storeFiles,
	}
	if err := st.SaveTorrent(ctx, t); err != nil {
		log.Printf("save torrent %s: %v", infohashHex, err)
		return
	}

	// Optionally save the .torrent file to disk.
	if cfg.TorrentDir != "" {
		writeTorrentFile(cfg.TorrentDir, infohashHex, res.Info)
	}
	log.Printf("meta: saved %s  %s  (%d files, %d bytes)", infohashHex, name, len(files), length)
}

// writeTorrentFile saves a minimal .torrent containing just the info dict.
func writeTorrentFile(dir, infohash string, info []byte) {
	// Build a wrapper { "info": <decoded info> }
	v, err := bencode.DecodeAll(info)
	if err != nil {
		return
	}
	wrap := map[string]any{"info": v}
	out, err := bencode.Encode(wrap)
	if err != nil {
		return
	}
	path := filepath.Join(dir, infohash+".torrent")
	if err := os.WriteFile(path, out, 0o644); err != nil {
		log.Printf("write torrent %s: %v", path, err)
	}
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

var _ = errors.New // suppress unused if errors package becomes unused
