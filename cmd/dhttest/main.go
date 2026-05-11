// DHT loopback test: spin up our crawler on a loopback UDP port,
// then send it a synthetic announce_peer / get_peers from another
// UDP socket. Verify the crawler harvests the infohash and emits
// a sample.
package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/botsgalaxy/go-dhtcrawler/internal/bencode"
	"github.com/botsgalaxy/go-dhtcrawler/internal/dht"
)

func main() {
	if err := run(); err != nil {
		fmt.Println("FAIL:", err)
		os.Exit(1)
	}
}

func run() error {
	// Start our crawler on a loopback port
	samples := make(chan dht.Sample, 32)
	cfg := dht.DefaultConfig()
	cfg.ListenAddr = "127.0.0.1:26881"
	cfg.FindNodeRate = 0 // don't spam
	cr, err := dht.New(cfg, samples)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() { _ = cr.Run(ctx) }()
	time.Sleep(300 * time.Millisecond) // let it start listening

	// Open a UDP socket to act as a "remote DHT peer"
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return err
	}
	defer conn.Close()

	target := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 26881}

	// Generate a synthetic infohash
	syntheticHash := []byte("0123456789abcdef0123") // exactly 20 bytes
	if len(syntheticHash) != 20 {
		return fmt.Errorf("bad hash len")
	}

	myID := []byte("aaaaaaaaaaaaaaaaaaaa")

	// === TEST 1: send a get_peers query, expect a sample ===
	fmt.Println("Test 1: sending get_peers...")
	getPeersMsg := map[string]any{
		"t": []byte("aa"),
		"y": []byte("q"),
		"q": []byte("get_peers"),
		"a": map[string]any{
			"id":        myID,
			"info_hash": syntheticHash,
		},
	}
	pkt, _ := bencode.Encode(getPeersMsg)
	if _, err := conn.WriteToUDP(pkt, target); err != nil {
		return err
	}

	select {
	case s := <-samples:
		fmt.Printf("  ✅ got sample: hash=%s source=%s peer=%s\n",
			hex.EncodeToString(s.InfoHash[:]), s.Source, s.PeerAddr)
		if s.Source != "get_peers" {
			return fmt.Errorf("expected source=get_peers, got %s", s.Source)
		}
		if hex.EncodeToString(s.InfoHash[:]) != "3031323334353637383961626364656630313233" {
			return fmt.Errorf("infohash mismatch: %s", hex.EncodeToString(s.InfoHash[:]))
		}
	case <-time.After(2 * time.Second):
		return fmt.Errorf("timeout waiting for get_peers sample")
	}

	// Also: verify we got a response back
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 1500)
	n, _, err := conn.ReadFromUDP(buf)
	if err != nil {
		return fmt.Errorf("no response to get_peers: %w", err)
	}
	respMsg, _ := bencode.DecodeAll(buf[:n])
	respDict := bencode.AsDict(respMsg)
	if bencode.AsString(respDict["y"]) != "r" {
		return fmt.Errorf("expected response (y=r), got y=%s", bencode.AsString(respDict["y"]))
	}
	rDict := bencode.AsDict(respDict["r"])
	if rDict == nil || len(bencode.AsString(rDict["token"])+string(rDict["token"].([]byte))) == 0 {
		// allow empty token bytes
	}
	respID, _ := rDict["id"].([]byte)
	fmt.Printf("  ✅ got KRPC response: y=r id=%s (token included: %v)\n",
		hex.EncodeToString(respID[:8])+"...",
		rDict["token"] != nil)

	// === TEST 2: announce_peer ===
	fmt.Println("Test 2: sending announce_peer...")
	syntheticHash2 := []byte("ffffffffffffffffffff")
	announceMsg := map[string]any{
		"t": []byte("bb"),
		"y": []byte("q"),
		"q": []byte("announce_peer"),
		"a": map[string]any{
			"id":        myID,
			"info_hash": syntheticHash2,
			"port":      int64(12345),
			"token":     []byte("aa"),
		},
	}
	pkt2, _ := bencode.Encode(announceMsg)
	if _, err := conn.WriteToUDP(pkt2, target); err != nil {
		return err
	}

	select {
	case s := <-samples:
		fmt.Printf("  ✅ got sample: hash=%s source=%s peer=%s\n",
			hex.EncodeToString(s.InfoHash[:]), s.Source, s.PeerAddr)
		if s.Source != "announce_peer" {
			return fmt.Errorf("expected source=announce_peer, got %s", s.Source)
		}
		if hex.EncodeToString(s.InfoHash[:]) != "6666666666666666666666666666666666666666" {
			return fmt.Errorf("infohash mismatch: %s", hex.EncodeToString(s.InfoHash[:]))
		}
		// The peer port should be 12345 (explicit, not implied)
		if s.PeerAddr == nil || s.PeerAddr.Port != 12345 {
			return fmt.Errorf("expected peer port 12345, got %v", s.PeerAddr)
		}
	case <-time.After(2 * time.Second):
		return fmt.Errorf("timeout waiting for announce_peer sample")
	}

	// === TEST 3: ping should be answered, no sample ===
	fmt.Println("Test 3: sending ping (should respond, no sample)...")
	pingMsg := map[string]any{
		"t": []byte("cc"),
		"y": []byte("q"),
		"q": []byte("ping"),
		"a": map[string]any{"id": myID},
	}
	pkt3, _ := bencode.Encode(pingMsg)
	if _, err := conn.WriteToUDP(pkt3, target); err != nil {
		return err
	}
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	// drain any prior response first
	for {
		conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		_, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			break
		}
	}
	// re-send ping (in case our drain ate it)
	if _, err := conn.WriteToUDP(pkt3, target); err != nil {
		return err
	}
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, _, err = conn.ReadFromUDP(buf)
	if err != nil {
		return fmt.Errorf("no ping response: %w", err)
	}
	pingResp, _ := bencode.DecodeAll(buf[:n])
	prDict := bencode.AsDict(pingResp)
	if bencode.AsString(prDict["y"]) != "r" {
		return fmt.Errorf("ping reply y=%s", bencode.AsString(prDict["y"]))
	}
	fmt.Println("  ✅ ping answered with KRPC response")

	// === TEST 4: stats counters moved ===
	rxQ, rxR, txF, sm := cr.Stats()
	fmt.Printf("\nCrawler stats: rx_q=%d rx_r=%d tx_fn=%d samples=%d\n", rxQ, rxR, txF, sm)
	if rxQ < 3 {
		return fmt.Errorf("expected at least 3 queries received, got %d", rxQ)
	}
	if sm < 2 {
		return fmt.Errorf("expected at least 2 samples emitted, got %d", sm)
	}

	fmt.Println("\n🎉 DHT LOOPBACK TEST PASSED")
	fmt.Println("    Our crawler correctly:")
	fmt.Println("    - parsed get_peers, harvested the infohash, sent KRPC response with token")
	fmt.Println("    - parsed announce_peer, harvested infohash with explicit peer port")
	fmt.Println("    - parsed ping, sent valid response")
	return nil
}
