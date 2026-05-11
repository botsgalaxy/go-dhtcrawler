// Self-contained interop test:
//   - Start anacrolix/torrent (the reference Go BitTorrent implementation)
//     as a seeder for a synthetic torrent on localhost
//   - Run our internal/metadata.Fetch against it
//   - Verify SHA1, parse the result
//
// If our BEP-9 implementation interoperates correctly with a third-party
// BT client, that's a strong correctness signal independent of any
// network firewall.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"time"

	atorrent "github.com/anacrolix/torrent"
	abencode "github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"

	"github.com/botsgalaxy/go-dhtcrawler/internal/metadata"
)

func main() {
	if err := run(); err != nil {
		fmt.Println("FAIL:", err)
		os.Exit(1)
	}
}

func run() error {
	dataDir := "/tmp/interop-data"
	os.RemoveAll(dataDir)
	os.MkdirAll(dataDir, 0o755)

	// 1. Build a synthetic torrent
	payload := make([]byte, 65536) // 64 KiB
	rand.Read(payload)
	if err := os.WriteFile(dataDir+"/payload.bin", payload, 0o644); err != nil {
		return err
	}

	info := metainfo.Info{
		PieceLength: 16 * 1024,
		Name:        "interop-test-payload",
		Length:      int64(len(payload)),
	}
	npieces := (info.Length + info.PieceLength - 1) / info.PieceLength
	pieces := make([]byte, 0, 20*npieces)
	for i := int64(0); i < npieces; i++ {
		start := i * info.PieceLength
		end := start + info.PieceLength
		if end > info.Length {
			end = info.Length
		}
		h := sha1.Sum(payload[start:end])
		pieces = append(pieces, h[:]...)
	}
	info.Pieces = pieces

	infoBytes, err := abencode.Marshal(info)
	if err != nil {
		return err
	}
	mi := metainfo.MetaInfo{InfoBytes: infoBytes}
	infoHash := mi.HashInfoBytes()
	fmt.Printf("infohash: %s\n", hex.EncodeToString(infoHash[:]))

	// Rename payload to "interop-test-payload" matching info.Name
	os.Rename(dataDir+"/payload.bin", dataDir+"/interop-test-payload")

	// 2. Start anacrolix seeder
	cfg := atorrent.NewDefaultClientConfig()
	cfg.DataDir = dataDir
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.Seed = true
	cfg.ListenPort = 17890
	cfg.DisableIPv6 = true
	cfg.DefaultStorage = storage.NewFileWithCompletion(dataDir, storage.NewMapPieceCompletion())

	client, err := atorrent.NewClient(cfg)
	if err != nil {
		return fmt.Errorf("anacrolix client: %w", err)
	}
	defer client.Close()

	t, err := client.AddTorrent(&mi)
	if err != nil {
		return fmt.Errorf("add torrent: %w", err)
	}
	<-t.GotInfo()
	t.VerifyData()
	fmt.Println("anacrolix seeder ready, listening on :17890")

	// Brief settle
	time.Sleep(500 * time.Millisecond)

	// 3. Use OUR fetcher to download the metadata from it
	peer := &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 17890}
	myID := metadata.RandomPeerID()
	var ih [20]byte
	copy(ih[:], infoHash[:])

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	fmt.Println("fetching metadata via our BEP-9 implementation...")
	res, err := metadata.Fetch(ctx, peer, ih, myID)
	if err != nil {
		return fmt.Errorf("our fetch failed: %w", err)
	}

	// 4. Verify SHA1
	sum := sha1.Sum(res.Info)
	if sum != ih {
		return fmt.Errorf("sha1 mismatch: got %x, want %x", sum, ih)
	}
	fmt.Printf("✅ SHA1 verified: %s == %s\n",
		hex.EncodeToString(sum[:]), hex.EncodeToString(ih[:]))

	// 5. Parse via our parser
	name, length, files, err := metadata.ParseInfo(res.Info)
	if err != nil {
		return fmt.Errorf("parse: %w", err)
	}
	fmt.Printf("✅ parsed: name=%q length=%d files=%d\n", name, length, len(files))

	if name != "interop-test-payload" {
		return fmt.Errorf("name mismatch: got %q", name)
	}
	if length != 65536 {
		return fmt.Errorf("length mismatch: got %d", length)
	}

	fmt.Println("\n🎉 INTEROP TEST PASSED")
	fmt.Println("    Our BEP-9 implementation correctly downloads and parses")
	fmt.Println("    metadata from a third-party (anacrolix/torrent) seeder.")
	return nil
}
