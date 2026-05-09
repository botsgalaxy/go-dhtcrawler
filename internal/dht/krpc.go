package dht

import (
	"github.com/botsgalaxy/go-dhtcrawler/internal/bencode"
)

// KRPC message types per BEP-5:
//   { "t": <txid>, "y": "q", "q": <method>, "a": {<args>} }   -- query
//   { "t": <txid>, "y": "r", "r": {<result>} }                -- response
//   { "t": <txid>, "y": "e", "e": [<code>, <msg>] }           -- error

// Query is a parsed incoming KRPC query.
type Query struct {
	TxID   []byte
	Method string // "ping", "find_node", "get_peers", "announce_peer"
	NodeID ID     // sender's claimed ID
	// Method-specific:
	Target     ID    // find_node
	InfoHash   ID    // get_peers, announce_peer
	Token      []byte
	Port       int
	ImpliedSrc bool // implied_port flag for announce_peer
}

// ParseQuery extracts a Query from a decoded KRPC dict. Returns false
// if the message isn't a valid query.
func ParseQuery(msg map[string]any) (*Query, bool) {
	if bencode.AsString(msg["y"]) != "q" {
		return nil, false
	}
	tx, _ := msg["t"].([]byte)
	method := bencode.AsString(msg["q"])
	args := bencode.AsDict(msg["a"])
	if method == "" || args == nil {
		return nil, false
	}
	idBytes, _ := args["id"].([]byte)
	if len(idBytes) != IDLen {
		return nil, false
	}
	q := &Query{
		TxID:   tx,
		Method: method,
		NodeID: IDFromBytes(idBytes),
	}
	switch method {
	case "find_node":
		t, _ := args["target"].([]byte)
		if len(t) == IDLen {
			q.Target = IDFromBytes(t)
		}
	case "get_peers":
		h, _ := args["info_hash"].([]byte)
		if len(h) == IDLen {
			q.InfoHash = IDFromBytes(h)
		}
	case "announce_peer":
		h, _ := args["info_hash"].([]byte)
		if len(h) == IDLen {
			q.InfoHash = IDFromBytes(h)
		}
		q.Token, _ = args["token"].([]byte)
		q.Port = int(bencode.AsInt(args["port"]))
		q.ImpliedSrc = bencode.AsInt(args["implied_port"]) != 0
	}
	return q, true
}

// Response is a parsed incoming KRPC response.
type Response struct {
	TxID   []byte
	NodeID ID
	Nodes  []CompactNode
	Token  []byte
}

// ParseResponse extracts a Response from a decoded KRPC dict.
func ParseResponse(msg map[string]any) (*Response, bool) {
	if bencode.AsString(msg["y"]) != "r" {
		return nil, false
	}
	r := bencode.AsDict(msg["r"])
	if r == nil {
		return nil, false
	}
	tx, _ := msg["t"].([]byte)
	idBytes, _ := r["id"].([]byte)
	if len(idBytes) != IDLen {
		return nil, false
	}
	resp := &Response{
		TxID:   tx,
		NodeID: IDFromBytes(idBytes),
	}
	if nb, ok := r["nodes"].([]byte); ok {
		resp.Nodes = DecodeCompactNodes(nb)
	}
	if tok, ok := r["token"].([]byte); ok {
		resp.Token = tok
	}
	return resp, true
}

// MakeFindNode builds a find_node query.
func MakeFindNode(txID []byte, selfID, target ID) []byte {
	msg := map[string]any{
		"t": txID,
		"y": []byte("q"),
		"q": []byte("find_node"),
		"a": map[string]any{
			"id":     selfID[:],
			"target": target[:],
		},
	}
	b, _ := bencode.Encode(msg)
	return b
}

// MakePingResponse builds a response to ping.
func MakePingResponse(txID []byte, selfID ID) []byte {
	msg := map[string]any{
		"t": txID,
		"y": []byte("r"),
		"r": map[string]any{"id": selfID[:]},
	}
	b, _ := bencode.Encode(msg)
	return b
}

// MakeFindNodeResponse builds a response to find_node with empty nodes
// (a passive crawler doesn't track peers).
func MakeFindNodeResponse(txID []byte, selfID ID) []byte {
	msg := map[string]any{
		"t": txID,
		"y": []byte("r"),
		"r": map[string]any{
			"id":    selfID[:],
			"nodes": []byte{},
		},
	}
	b, _ := bencode.Encode(msg)
	return b
}

// MakeGetPeersResponse builds a response to get_peers. We always return
// "no peers, but here are some nodes" - and we return empty nodes since
// we don't maintain a routing table. The token field is required.
func MakeGetPeersResponse(txID []byte, selfID ID, token []byte) []byte {
	msg := map[string]any{
		"t": txID,
		"y": []byte("r"),
		"r": map[string]any{
			"id":    selfID[:],
			"token": token,
			"nodes": []byte{},
		},
	}
	b, _ := bencode.Encode(msg)
	return b
}

// MakeAnnounceResponse builds an ack to announce_peer.
func MakeAnnounceResponse(txID []byte, selfID ID) []byte {
	msg := map[string]any{
		"t": txID,
		"y": []byte("r"),
		"r": map[string]any{"id": selfID[:]},
	}
	b, _ := bencode.Encode(msg)
	return b
}
