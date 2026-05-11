package main

import (
	"container/list"
	"net"
	"sync"
)

// peerHints is a bounded LRU mapping infohash -> recent peer addresses
// observed announcing it. The metadata fetcher consults this when it
// picks up an infohash from the queue: if peers are remembered for it,
// we can dial them directly for BEP-9 metadata exchange.
//
// We cap by number of distinct infohashes (max). Each infohash keeps up
// to peersPerHash addresses (most recent first, deduplicated). When we
// exceed max, the least-recently-touched infohash is evicted.
type peerHints struct {
	mu          sync.Mutex
	max         int
	ll          *list.List // front = most recent
	idx         map[string]*list.Element
	peersPerHash int
}

type peerHintEntry struct {
	infohash string
	peers    []*net.UDPAddr
}

func newPeerHints(max int) *peerHints {
	return &peerHints{
		max:          max,
		ll:           list.New(),
		idx:          make(map[string]*list.Element),
		peersPerHash: 8,
	}
}

// add records that addr is a peer for infohash. If unknown, the entry
// is created. The infohash is moved to the front (most recent).
func (p *peerHints) add(infohash string, addr *net.UDPAddr) {
	if addr == nil || addr.Port == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	if e, ok := p.idx[infohash]; ok {
		entry := e.Value.(*peerHintEntry)
		// Dedup; move to front of peers list.
		for i, existing := range entry.peers {
			if existing.IP.Equal(addr.IP) && existing.Port == addr.Port {
				// move to front
				entry.peers = append(entry.peers[:i], entry.peers[i+1:]...)
				entry.peers = append([]*net.UDPAddr{addr}, entry.peers...)
				p.ll.MoveToFront(e)
				return
			}
		}
		entry.peers = append([]*net.UDPAddr{addr}, entry.peers...)
		if len(entry.peers) > p.peersPerHash {
			entry.peers = entry.peers[:p.peersPerHash]
		}
		p.ll.MoveToFront(e)
		return
	}

	// New entry.
	entry := &peerHintEntry{
		infohash: infohash,
		peers:    []*net.UDPAddr{addr},
	}
	e := p.ll.PushFront(entry)
	p.idx[infohash] = e

	// Evict if over capacity.
	for p.ll.Len() > p.max {
		oldest := p.ll.Back()
		if oldest == nil {
			break
		}
		oe := oldest.Value.(*peerHintEntry)
		delete(p.idx, oe.infohash)
		p.ll.Remove(oldest)
	}
}

// get returns the known peers for infohash, or nil. The infohash is NOT
// promoted; reading is non-mutating to keep it cheap.
func (p *peerHints) get(infohash string) []*net.UDPAddr {
	p.mu.Lock()
	defer p.mu.Unlock()
	e, ok := p.idx[infohash]
	if !ok {
		return nil
	}
	entry := e.Value.(*peerHintEntry)
	out := make([]*net.UDPAddr, len(entry.peers))
	copy(out, entry.peers)
	return out
}

// size returns the number of tracked infohashes.
func (p *peerHints) size() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ll.Len()
}
