package dht

import (
	"context"
	"encoding/binary"
	"log"
	"math/rand"
	"net"
	"sync/atomic"
	"time"

	"github.com/botsgalaxy/go-dhtcrawler/internal/bencode"
)

// BootstrapNodes is the canonical list of public DHT bootstrap routers.
var BootstrapNodes = []string{
	"router.bittorrent.com:6881",
	"router.utorrent.com:6881",
	"dht.transmissionbt.com:6881",
	"dht.libtorrent.org:25401",
	"router.bitcomet.com:6881",
}

// Sample is an infohash observed via get_peers or announce_peer.
type Sample struct {
	InfoHash ID
	// PeerAddr is the announcing peer's address. Only set for
	// announce_peer events; for get_peers it's the querier's address.
	PeerAddr *net.UDPAddr
	// Source is "get_peers" or "announce_peer".
	Source string
}

// Config controls crawler behaviour.
type Config struct {
	// ListenAddr is the UDP bind address ("0.0.0.0:6881").
	ListenAddr string
	// MaxQueueSize bounds the outgoing find_node queue. When full, new
	// peers are dropped instead of letting memory grow unbounded.
	MaxQueueSize int
	// FindNodeRate is the target outgoing find_node rate (per second).
	// This is the main throttle on bandwidth and CPU.
	FindNodeRate int
	// JoinInterval is how often we re-bootstrap by querying the routers
	// with a fresh random target.
	JoinInterval time.Duration
}

// DefaultConfig returns sensible defaults.
func DefaultConfig() Config {
	return Config{
		ListenAddr:   "0.0.0.0:6881",
		MaxQueueSize: 10000,
		FindNodeRate: 200,
		JoinInterval: 1 * time.Minute,
	}
}

// Crawler is a passive DHT crawler. Use New, then call Run.
type Crawler struct {
	cfg     Config
	selfID  ID
	conn    *net.UDPConn
	samples chan Sample

	// queue of nodes we've heard about and want to find_node to
	queue chan CompactNode

	// stats
	rxQueries  atomic.Uint64
	rxResponse atomic.Uint64
	txFindNode atomic.Uint64
	samplesOut atomic.Uint64
}

// New creates a Crawler. samples is the channel onto which observed
// infohashes are pushed; it must have a buffer (or be drained) or the
// crawler will drop events.
func New(cfg Config, samples chan Sample) (*Crawler, error) {
	addr, err := net.ResolveUDPAddr("udp4", cfg.ListenAddr)
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp4", addr)
	if err != nil {
		return nil, err
	}
	// Buffer increase for high-throughput crawling.
	_ = conn.SetReadBuffer(2 * 1024 * 1024)
	_ = conn.SetWriteBuffer(2 * 1024 * 1024)
	return &Crawler{
		cfg:     cfg,
		selfID:  RandomID(),
		conn:    conn,
		samples: samples,
		queue:   make(chan CompactNode, cfg.MaxQueueSize),
	}, nil
}

// SelfID returns this crawler's randomly-chosen ID.
func (c *Crawler) SelfID() ID { return c.selfID }

// Stats returns current counters: (queries received, responses received,
// find_nodes sent, samples emitted).
func (c *Crawler) Stats() (uint64, uint64, uint64, uint64) {
	return c.rxQueries.Load(), c.rxResponse.Load(),
		c.txFindNode.Load(), c.samplesOut.Load()
}

// Run starts the crawler. It blocks until ctx is cancelled.
func (c *Crawler) Run(ctx context.Context) error {
	defer c.conn.Close()

	go c.bootstrapLoop(ctx)
	go c.findNodeLoop(ctx)

	// Read loop runs in main goroutine; stops when conn closes.
	go func() {
		<-ctx.Done()
		c.conn.SetReadDeadline(time.Now())
	}()

	buf := make([]byte, 1500)
	for {
		n, raddr, err := c.conn.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			// transient read errors (ICMP unreachable etc.) - keep going
			continue
		}
		c.handlePacket(buf[:n], raddr)
	}
}

// bootstrapLoop periodically asks the public routers (and any peers
// we know of) for nodes near a random target. This both seeds our queue
// and keeps us "in" the network.
func (c *Crawler) bootstrapLoop(ctx context.Context) {
	join := func() {
		for _, host := range BootstrapNodes {
			addr, err := net.ResolveUDPAddr("udp4", host)
			if err != nil {
				continue
			}
			target := RandomID()
			c.sendFindNode(addr, c.selfID, target)
		}
	}
	join()
	t := time.NewTicker(c.cfg.JoinInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			join()
		}
	}
}

// findNodeLoop drains the queue and sends find_node queries at a
// throttled rate. Each query uses a "neighbor ID" close to the target's
// own ID, so the recipient is more likely to keep us in their bucket.
func (c *Crawler) findNodeLoop(ctx context.Context) {
	if c.cfg.FindNodeRate <= 0 {
		return
	}
	interval := time.Second / time.Duration(c.cfg.FindNodeRate)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			select {
			case n := <-c.queue:
				// Use a "neighbor" ID so we appear close to the recipient.
				src := NeighborID(n.ID, c.selfID, 15)
				target := RandomID()
				c.sendFindNode(n.Addr, src, target)
			default:
				// queue empty - nothing to do
			}
		}
	}
}

func (c *Crawler) sendFindNode(addr *net.UDPAddr, srcID, target ID) {
	tx := txID()
	pkt := MakeFindNode(tx, srcID, target)
	_, err := c.conn.WriteToUDP(pkt, addr)
	if err == nil {
		c.txFindNode.Add(1)
	}
}

// handlePacket is called for every received UDP datagram.
func (c *Crawler) handlePacket(data []byte, raddr *net.UDPAddr) {
	v, err := bencode.DecodeAll(data)
	if err != nil {
		return
	}
	msg, ok := v.(map[string]any)
	if !ok {
		return
	}
	y := bencode.AsString(msg["y"])
	switch y {
	case "q":
		c.rxQueries.Add(1)
		c.handleQuery(msg, raddr)
	case "r":
		c.rxResponse.Add(1)
		c.handleResponse(msg, raddr)
	}
	// errors ("e") are ignored
}

func (c *Crawler) handleQuery(msg map[string]any, raddr *net.UDPAddr) {
	q, ok := ParseQuery(msg)
	if !ok {
		return
	}

	// Use a neighbor ID so we look close to whatever they asked about.
	// This is the key trick: the more often we're "near" the queried
	// hash, the more often peers cache us, the more queries we receive.
	var srcID ID
	switch q.Method {
	case "find_node":
		srcID = NeighborID(q.Target, c.selfID, 15)
		_, _ = c.conn.WriteToUDP(MakeFindNodeResponse(q.TxID, srcID), raddr)
	case "get_peers":
		srcID = NeighborID(q.InfoHash, c.selfID, 15)
		// Token is opaque to peers; we use a fixed value since we don't
		// validate announce_peer authenticity.
		token := []byte("aa")
		_, _ = c.conn.WriteToUDP(MakeGetPeersResponse(q.TxID, srcID, token), raddr)
		c.emitSample(Sample{
			InfoHash: q.InfoHash,
			PeerAddr: raddr,
			Source:   "get_peers",
		})
	case "announce_peer":
		srcID = c.selfID
		_, _ = c.conn.WriteToUDP(MakeAnnounceResponse(q.TxID, srcID), raddr)
		// announce_peer is the strongest signal - a peer is actively
		// announcing they have this torrent.
		peerAddr := raddr
		if !q.ImpliedSrc && q.Port > 0 {
			peerAddr = &net.UDPAddr{IP: raddr.IP, Port: q.Port}
		}
		c.emitSample(Sample{
			InfoHash: q.InfoHash,
			PeerAddr: peerAddr,
			Source:   "announce_peer",
		})
	case "ping":
		srcID = c.selfID
		_, _ = c.conn.WriteToUDP(MakePingResponse(q.TxID, srcID), raddr)
	}

	// Add the querier to our find_node queue, since they're a live node.
	if !isZero(q.NodeID) {
		c.enqueue(CompactNode{ID: q.NodeID, Addr: raddr})
	}
}

func (c *Crawler) handleResponse(msg map[string]any, raddr *net.UDPAddr) {
	r, ok := ParseResponse(msg)
	if !ok {
		return
	}
	for _, n := range r.Nodes {
		if n.Addr.Port == 0 {
			continue
		}
		c.enqueue(n)
	}
}

func (c *Crawler) enqueue(n CompactNode) {
	select {
	case c.queue <- n:
	default:
		// queue full - drop
	}
}

func (c *Crawler) emitSample(s Sample) {
	select {
	case c.samples <- s:
		c.samplesOut.Add(1)
	default:
		// sample channel full - drop, the consumer is too slow
	}
}

// txID returns a short random transaction ID. KRPC convention is 2 bytes.
func txID() []byte {
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], uint16(rand.Uint32()))
	return b[:]
}

func isZero(id ID) bool {
	for _, b := range id {
		if b != 0 {
			return false
		}
	}
	return true
}

// LogStats logs crawler stats periodically. Convenience helper.
func (c *Crawler) LogStats(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	var lastSamples uint64
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			rq, rr, tx, sm := c.Stats()
			delta := sm - lastSamples
			lastSamples = sm
			log.Printf("dht: rx_q=%d rx_r=%d tx_fn=%d samples=%d (+%d in %s) qlen=%d",
				rq, rr, tx, sm, delta, every, len(c.queue))
		}
	}
}
