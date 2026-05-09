// Package dht implements a passive BitTorrent Mainline DHT crawler.
//
// Unlike a full DHT client, a passive crawler does not maintain a routing
// table or serve real lookups. It exists to attract incoming get_peers and
// announce_peer queries, from which it harvests infohashes.
//
// Technique:
//   1. Bootstrap by sending find_node to known routers.
//   2. Respond truthfully (or close enough) to incoming queries.
//   3. Periodically send find_node to peers we've seen, with a random
//      target, to keep ourselves visible in others' routing tables.
//   4. Each get_peers / announce_peer received reveals an infohash that
//      someone in the swarm is actively interested in.
package dht

import (
	"crypto/rand"
	"encoding/hex"
	"net"
)

// IDLen is the length of a DHT node ID / infohash in bytes (160 bits).
const IDLen = 20

// ID is a 20-byte DHT node ID or infohash.
type ID [IDLen]byte

// RandomID returns a cryptographically random ID.
func RandomID() ID {
	var id ID
	_, _ = rand.Read(id[:])
	return id
}

// IDFromBytes copies up to 20 bytes into an ID. Excess is truncated;
// short input is zero-padded.
func IDFromBytes(b []byte) ID {
	var id ID
	copy(id[:], b)
	return id
}

// Hex returns the hex-encoded form of an ID (40 chars, lowercase).
func (id ID) Hex() string { return hex.EncodeToString(id[:]) }

// IDFromHex parses a 40-char hex string.
func IDFromHex(s string) (ID, bool) {
	var id ID
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != IDLen {
		return id, false
	}
	copy(id[:], b)
	return id, true
}

// NeighborID generates an ID that shares the first prefixBytes bytes with
// target, with the rest copied from self. This is the "Sybil" trick that
// makes us appear close to many infohashes in the keyspace, so peers send
// us their queries.
func NeighborID(target, self ID, prefixBytes int) ID {
	if prefixBytes > IDLen {
		prefixBytes = IDLen
	}
	var out ID
	copy(out[:prefixBytes], target[:prefixBytes])
	copy(out[prefixBytes:], self[prefixBytes:])
	return out
}

// CompactNode is the 26-byte compact representation used in DHT messages:
// 20-byte node ID + 4-byte IPv4 + 2-byte port (big-endian).
type CompactNode struct {
	ID   ID
	Addr *net.UDPAddr
}

// EncodeCompactNodes packs nodes into the compact "nodes" format.
func EncodeCompactNodes(nodes []CompactNode) []byte {
	out := make([]byte, 0, len(nodes)*26)
	for _, n := range nodes {
		ip4 := n.Addr.IP.To4()
		if ip4 == nil {
			continue
		}
		out = append(out, n.ID[:]...)
		out = append(out, ip4...)
		port := uint16(n.Addr.Port)
		out = append(out, byte(port>>8), byte(port))
	}
	return out
}

// DecodeCompactNodes parses a compact "nodes" string.
func DecodeCompactNodes(b []byte) []CompactNode {
	var out []CompactNode
	for len(b) >= 26 {
		var id ID
		copy(id[:], b[:20])
		ip := net.IPv4(b[20], b[21], b[22], b[23])
		port := int(b[24])<<8 | int(b[25])
		if port == 0 {
			b = b[26:]
			continue
		}
		out = append(out, CompactNode{
			ID:   id,
			Addr: &net.UDPAddr{IP: ip, Port: port},
		})
		b = b[26:]
	}
	return out
}
