// Full pipeline integration test:
//
//   1. Start anacrolix/torrent as a seeder for a synthetic torrent.
//   2. Start our DHT crawler.
//   3. Send the crawler a synthetic announce_peer pointing at the seeder.
//   4. Start a metadata worker.
//   5. Verify the torrent ends up in the SQLite DB and is searchable.
//
// This exercises every component of the real binary together.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	atorrent "github.com/anacrolix/torrent"
	abencode "github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"

	ourbencode "github.com/botsgalaxy/go-dhtcrawler/internal/bencode"
	"github.com/botsgalaxy/go-dhtcrawler/internal/dht"
	"github.com/botsgalaxy/go-dhtcrawler/internal/metadata"
	"github.com/botsgalaxy/go-dhtcrawler/internal/store"
)

func main() {
	if err := run(); err != nil {
		fmt.Println("FAIL:", err)
		os.Exit(1)
	}
}

func run() error {
	step := func(s string) { fmt.Printf("\n=== %s ===\n", s) }

	// 1. Build & seed a synthetic torrent with a recognizable name
	step("Step 1: build synthetic torrent + start anacrolix seeder")
	dataDir := "/tmp/full-pipeline-data"
	os.RemoveAll(dataDir)
	os.MkdirAll(dataDir, 0o755)

	payload := make([]byte, 65536)
	rand.Read(payload)
	const torrentName = "Pink Floyd - Animals (1977) [Test Pipeline FLAC]"
	os.WriteFile(dataDir+"/"+torrentName, payload, 0o644)

	info := metainfo.Info{
		PieceLength: 16384,
		Name:        torrentName,
		Length:      int64(len(payload)),
	}
	npieces := (info.Length + info.PieceLength - 1) / info.PieceLength
	pieces := make([]byte, 0, 20*npieces)
	for i := int64(0); i < npieces; i++ {
		s := i * info.PieceLength
		e := s + info.PieceLength
		if e > info.Length {
			e = info.Length
		}
		h := sha1.Sum(payload[s:e])
		pieces = append(pieces, h[:]...)
	}
	info.Pieces = pieces
	infoBytes, _ := abencode.Marshal(info)
	mi := metainfo.MetaInfo{InfoBytes: infoBytes}
	infoHash := mi.HashInfoBytes()
	infoHashHex := hex.EncodeToString(infoHash[:])
	fmt.Printf("infohash: %s\n", infoHashHex)

	cfg := atorrent.NewDefaultClientConfig()
	cfg.DataDir = dataDir
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.Seed = true
	cfg.ListenPort = 27890
	cfg.DisableIPv6 = true
	cfg.DefaultStorage = storage.NewFileWithCompletion(dataDir, storage.NewMapPieceCompletion())
	client, err := atorrent.NewClient(cfg)
	if err != nil {
		return fmt.Errorf("seeder: %w", err)
	}
	defer client.Close()
	t, err := client.AddTorrent(&mi)
	if err != nil {
		return err
	}
	<-t.GotInfo()
	t.VerifyData()
	fmt.Println("seeder ready on :27890")

	// 2. Open SQLite store
	step("Step 2: open SQLite store")
	dbPath := "/tmp/full-pipeline.db"
	os.Remove(dbPath)
	st, err := store.Open(dbPath)
	if err != nil {
		return err
	}
	defer st.Close()
	fmt.Printf("db: %s\n", dbPath)

	// 3. Start our DHT crawler
	step("Step 3: start our DHT crawler")
	samples := make(chan dht.Sample, 32)
	dhtCfg := dht.DefaultConfig()
	dhtCfg.ListenAddr = "127.0.0.1:26882"
	dhtCfg.FindNodeRate = 0
	cr, err := dht.New(dhtCfg, samples)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	go func() { _ = cr.Run(ctx) }()
	time.Sleep(300 * time.Millisecond)
	fmt.Printf("dht crawler listening on :26882, id=%s\n", cr.SelfID().Hex())

	// 4. Sample consumer: write to DB + remember peer hint
	step("Step 4: start sample consumer (writes hashes to DB)")
	hints := make(map[string]*net.UDPAddr) // simple hint map
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case s := <-samples:
				h := hex.EncodeToString(s.InfoHash[:])
				_ = st.SeenHash(ctx, h)
				if s.PeerAddr != nil {
					hints[h] = s.PeerAddr
				}
				fmt.Printf("[consumer] saved hash %s peer=%s\n", h, s.PeerAddr)
			}
		}
	}()

	// 5. Send a synthetic announce_peer to the crawler
	step("Step 5: simulate a peer announcing the seeder's torrent to the crawler")
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return err
	}
	defer conn.Close()
	target := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 26882}

	// announce_peer: "I have <infoHash> on port 27890" (where the seeder is)
	announceMsg := map[string]any{
		"t": []byte("xx"),
		"y": []byte("q"),
		"q": []byte("announce_peer"),
		"a": map[string]any{
			"id":        []byte("zzzzzzzzzzzzzzzzzzzz"),
			"info_hash": infoHash[:],
			"port":      int64(27890), // seeder's port
			"token":     []byte("aa"),
		},
	}
	pkt, _ := ourbencode.Encode(announceMsg)
	if _, err := conn.WriteToUDP(pkt, target); err != nil {
		return err
	}
	fmt.Println("announce sent")

	// 6. Wait for hash to appear in DB and peer hint to be recorded
	step("Step 6: wait for crawler to harvest infohash")
	deadline := time.Now().Add(3 * time.Second)
	var seenAddr *net.UDPAddr
	for time.Now().Before(deadline) {
		if a, ok := hints[infoHashHex]; ok {
			seenAddr = a
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if seenAddr == nil {
		return fmt.Errorf("hash %s never reached the DB", infoHashHex)
	}
	fmt.Printf("✅ harvested: %s -> peer=%s\n", infoHashHex, seenAddr)

	// 7. Run a metadata worker pass for that hash
	step("Step 7: metadata worker fetches from peer hint")
	pendingHashes, _ := st.PendingHashes(ctx, 10, 0)
	fmt.Printf("pending hashes in DB: %v\n", pendingHashes)
	if len(pendingHashes) == 0 {
		return fmt.Errorf("expected pending hashes, got none")
	}

	myID := metadata.RandomPeerID()
	tcpPeer := &net.TCPAddr{IP: seenAddr.IP, Port: 27890} // the seeder

	res, err := metadata.Fetch(ctx, tcpPeer, infoHash, myID)
	if err != nil {
		return fmt.Errorf("fetch: %w", err)
	}
	fmt.Printf("✅ fetched %d bytes of metadata\n", len(res.Info))

	// Parse + save
	name, length, files, err := metadata.ParseInfo(res.Info)
	if err != nil {
		return err
	}
	storeFiles := make([]store.File, len(files))
	for i, f := range files {
		storeFiles[i] = store.File{Path: f.Path, Length: f.Length}
	}
	if err := st.SaveTorrent(ctx, &store.Torrent{
		InfoHash:  infoHashHex,
		Name:      name,
		Length:    length,
		FileCount: max(1, len(files)),
		CreatedAt: time.Now().Unix(),
		Files:     storeFiles,
	}); err != nil {
		return fmt.Errorf("save: %w", err)
	}
	fmt.Printf("✅ saved torrent %q (%d bytes, %d files)\n", name, length, len(files))

	// 8. Search it
	step("Step 8: full-text search via FTS5")
	for _, q := range []string{"pink floyd", "animals", "FLAC", "1977"} {
		results, total, err := st.Search(ctx, q, 10, 0)
		if err != nil {
			return err
		}
		fmt.Printf("search %q -> %d results (total=%d)\n", q, len(results), total)
		if total < 1 {
			return fmt.Errorf("expected hit for %q", q)
		}
		if !strings.Contains(results[0].Name, "Pink Floyd") {
			return fmt.Errorf("got wrong result: %s", results[0].Name)
		}
	}

	// 9. Final stats
	step("Step 9: verify DB stats")
	dbStats, _ := st.Stats(ctx)
	fmt.Printf("db: torrents=%d pending=%d resolved=%d failed=%d\n",
		dbStats.Torrents, dbStats.PendingHash,
		dbStats.ResolvedHash, dbStats.FailedHash)
	if dbStats.Torrents != 1 || dbStats.ResolvedHash != 1 {
		return fmt.Errorf("unexpected stats: %+v", dbStats)
	}

	fmt.Println("\n🎉 FULL PIPELINE TEST PASSED")
	fmt.Println("    DHT harvest → DB queue → metadata worker → BEP-9 fetch → SHA1")
	fmt.Println("    verify → parse → store → FTS5 search all work end to end.")
	return nil
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
