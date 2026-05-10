// Package metadata implements BEP-9 (extension for peers to send metadata
// files), which lets us download a torrent's "info" dict directly from a
// peer that has the torrent. This is how a magnet link gets bootstrapped
// to a full torrent, and it's what we use to convert observed infohashes
// into torrent metadata for the database.
//
// Wire flow (per-peer):
//   1. TCP connect to peer.
//   2. Send standard BT handshake with reserved byte 5 bit 0x10 set
//      (extension protocol bit), and the 20-byte infohash.
//   3. Receive their handshake; verify protocol string and infohash.
//   4. Send our extended handshake (msg id 20, payload bencoded
//      {"m":{"ut_metadata": <our_id>}}).
//   5. Receive their extended handshake; learn their ut_metadata msg id
//      and the metadata_size.
//   6. Request pieces (16KiB each) until we have all of them.
//   7. Concatenate, verify SHA1(metadata) == infohash.
package metadata

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/botsgalaxy/go-dhtcrawler/internal/bencode"
)

// PieceSize is fixed by BEP-9 at 16 KiB.
const PieceSize = 16 * 1024

const (
	btProtocol = "BitTorrent protocol"
	// Reserved bytes in the handshake. Byte index 5 bit 0x10 == extension
	// protocol support (BEP-10).
	extensionBit = 0x10

	msgExtended       = 20
	extHandshakeID    = 0
	utMetadataLocalID = 1 // our local ut_metadata extended msg id
)

// Result is a successfully fetched piece of metadata.
type Result struct {
	InfoHash [20]byte
	// Info is the raw bencoded "info" dict bytes (suitable for
	// embedding in a .torrent file). SHA1(Info) == InfoHash.
	Info []byte
}

// Fetch attempts to download torrent metadata for infoHash from peer.
// On success, the returned Result contains the verified info dict.
func Fetch(ctx context.Context, peer *net.TCPAddr, infoHash [20]byte, peerID [20]byte) (*Result, error) {
	deadline := time.Now().Add(15 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}

	d := net.Dialer{Timeout: 5 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", peer.String())
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(deadline)

	// 1. BT handshake
	if err := sendHandshake(conn, infoHash, peerID); err != nil {
		return nil, fmt.Errorf("send handshake: %w", err)
	}
	peerHashBack, peerSupportsExt, err := readHandshake(conn)
	if err != nil {
		return nil, fmt.Errorf("read handshake: %w", err)
	}
	if peerHashBack != infoHash {
		return nil, errors.New("peer returned different infohash")
	}
	if !peerSupportsExt {
		return nil, errors.New("peer doesn't support extension protocol")
	}

	// 2. Extension handshake
	if err := sendExtHandshake(conn); err != nil {
		return nil, fmt.Errorf("send ext handshake: %w", err)
	}
	utMetaPeerID, totalSize, err := readUntilExtHandshake(conn)
	if err != nil {
		return nil, fmt.Errorf("ext handshake: %w", err)
	}
	if utMetaPeerID == 0 {
		return nil, errors.New("peer doesn't support ut_metadata")
	}
	if totalSize <= 0 || totalSize > 100*1024*1024 {
		return nil, fmt.Errorf("bad metadata_size %d", totalSize)
	}

	// 3. Fetch pieces
	npieces := (totalSize + PieceSize - 1) / PieceSize
	buf := make([]byte, totalSize)
	got := make([]bool, npieces)

	// Pipeline: request all, then read responses.
	for i := 0; i < npieces; i++ {
		if err := sendMetadataReq(conn, utMetaPeerID, i); err != nil {
			return nil, fmt.Errorf("request piece %d: %w", i, err)
		}
	}

	completed := 0
	for completed < npieces {
		piece, payload, err := readNextMetadataPiece(conn)
		if err != nil {
			return nil, fmt.Errorf("read piece: %w", err)
		}
		if piece < 0 || piece >= npieces || got[piece] {
			continue
		}
		off := piece * PieceSize
		end := off + len(payload)
		if end > totalSize {
			return nil, fmt.Errorf("piece %d overflows total size", piece)
		}
		copy(buf[off:end], payload)
		got[piece] = true
		completed++
	}

	// 4. Verify
	sum := sha1.Sum(buf)
	if sum != infoHash {
		return nil, errors.New("metadata sha1 mismatch")
	}
	return &Result{InfoHash: infoHash, Info: buf}, nil
}

// sendHandshake writes the standard BitTorrent handshake.
func sendHandshake(w io.Writer, infoHash, peerID [20]byte) error {
	buf := make([]byte, 0, 68)
	buf = append(buf, byte(len(btProtocol))) // 19
	buf = append(buf, btProtocol...)
	reserved := [8]byte{}
	reserved[5] = extensionBit
	buf = append(buf, reserved[:]...)
	buf = append(buf, infoHash[:]...)
	buf = append(buf, peerID[:]...)
	_, err := w.Write(buf)
	return err
}

// readHandshake reads and validates the peer's handshake. Returns the
// echoed infohash and whether the extension protocol is supported.
func readHandshake(r io.Reader) (infoHash [20]byte, ext bool, err error) {
	hs := make([]byte, 68)
	if _, err = io.ReadFull(r, hs); err != nil {
		return
	}
	if hs[0] != byte(len(btProtocol)) || string(hs[1:20]) != btProtocol {
		err = errors.New("not a BitTorrent peer")
		return
	}
	ext = hs[25]&extensionBit != 0
	copy(infoHash[:], hs[28:48])
	return
}

// sendExtHandshake announces our ut_metadata support.
func sendExtHandshake(w io.Writer) error {
	payload := map[string]any{
		"m": map[string]any{
			"ut_metadata": int64(utMetadataLocalID),
		},
	}
	b, err := bencode.Encode(payload)
	if err != nil {
		return err
	}
	return writeExtMsg(w, extHandshakeID, b, nil)
}

// sendMetadataReq sends a ut_metadata "request" for the given piece.
func sendMetadataReq(w io.Writer, peerExtID int, piece int) error {
	payload := map[string]any{
		"msg_type": int64(0), // request
		"piece":    int64(piece),
	}
	b, err := bencode.Encode(payload)
	if err != nil {
		return err
	}
	return writeExtMsg(w, peerExtID, b, nil)
}

// writeExtMsg writes a length-prefixed BT message of type 20 (extended)
// with the given extended-msg-id, dict payload, and optional trailing
// raw bytes.
func writeExtMsg(w io.Writer, extID int, dict []byte, trailing []byte) error {
	// length = 1 (msg type) + 1 (ext id) + len(dict) + len(trailing)
	totalLen := 2 + len(dict) + len(trailing)
	hdr := make([]byte, 4+2)
	binary.BigEndian.PutUint32(hdr[0:4], uint32(totalLen))
	hdr[4] = msgExtended
	hdr[5] = byte(extID)
	if _, err := w.Write(hdr); err != nil {
		return err
	}
	if _, err := w.Write(dict); err != nil {
		return err
	}
	if len(trailing) > 0 {
		if _, err := w.Write(trailing); err != nil {
			return err
		}
	}
	return nil
}

// readMessage reads one length-prefixed BT message. Returns (type, body)
// where body excludes the 1-byte type. Keep-alives (length 0) return
// type=255 as a sentinel.
func readMessage(r io.Reader) (msgType byte, body []byte, err error) {
	var lenBuf [4]byte
	if _, err = io.ReadFull(r, lenBuf[:]); err != nil {
		return
	}
	n := binary.BigEndian.Uint32(lenBuf[:])
	if n == 0 {
		return 255, nil, nil // keep-alive
	}
	if n > 1024*1024 {
		err = fmt.Errorf("message too large: %d", n)
		return
	}
	full := make([]byte, n)
	if _, err = io.ReadFull(r, full); err != nil {
		return
	}
	return full[0], full[1:], nil
}

// readUntilExtHandshake reads messages until the peer's extension
// handshake arrives, then returns the peer's ut_metadata id and the
// metadata size.
func readUntilExtHandshake(r io.Reader) (utMetaID int, metaSize int, err error) {
	for {
		t, body, e := readMessage(r)
		if e != nil {
			return 0, 0, e
		}
		if t != msgExtended {
			continue
		}
		if len(body) < 1 {
			continue
		}
		if body[0] != extHandshakeID {
			continue
		}
		dict, e := bencode.DecodeAll(body[1:])
		if e != nil {
			return 0, 0, e
		}
		d := bencode.AsDict(dict)
		m := bencode.AsDict(d["m"])
		if m == nil {
			return 0, 0, errors.New("ext handshake missing m")
		}
		utMetaID = int(bencode.AsInt(m["ut_metadata"]))
		metaSize = int(bencode.AsInt(d["metadata_size"]))
		return
	}
}

// readNextMetadataPiece reads messages until a ut_metadata "data" arrives,
// returning piece index and payload.
func readNextMetadataPiece(r io.Reader) (piece int, payload []byte, err error) {
	for {
		t, body, e := readMessage(r)
		if e != nil {
			return 0, nil, e
		}
		if t != msgExtended || len(body) < 1 {
			continue
		}
		// We sent ut_metadata as our local id 1, so peers' "data"
		// messages will arrive with extID = 1.
		if body[0] != utMetadataLocalID {
			continue
		}
		// Parse the bencoded prefix; the data payload follows it.
		v, n, e := bencode.Decode(body[1:])
		if e != nil {
			return 0, nil, e
		}
		dict := bencode.AsDict(v)
		msgType := bencode.AsInt(dict["msg_type"])
		piece = int(bencode.AsInt(dict["piece"]))
		switch msgType {
		case 1: // data
			payload = body[1+n:]
			return piece, payload, nil
		case 2: // reject
			return 0, nil, fmt.Errorf("peer rejected piece %d", piece)
		default:
			// request from peer - ignore (we don't have data)
			continue
		}
	}
}

// FetchAny tries multiple peers until one yields metadata. Returns the
// first success.
func FetchAny(ctx context.Context, peers []*net.TCPAddr, infoHash [20]byte, peerID [20]byte) (*Result, error) {
	if len(peers) == 0 {
		return nil, errors.New("no peers")
	}
	var lastErr error
	for _, p := range peers {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		r, err := Fetch(ctx, p, infoHash, peerID)
		if err == nil {
			return r, nil
		}
		lastErr = err
	}
	return nil, lastErr
}

// RandomPeerID returns a random 20-byte peer id with a recognizable prefix.
// "-DC0001-" is in the Azureus-style format ("DC" = dhtcrawler).
func RandomPeerID() [20]byte {
	var id [20]byte
	copy(id[:], "-DC0001-")
	now := time.Now().UnixNano()
	binary.LittleEndian.PutUint64(id[8:], uint64(now))
	return id
}

// ParseInfo extracts a torrent's name, total length, and file list from
// a verified info-dict. Returns:
//   - name: the torrent's primary name (single file or root dir)
//   - length: total length in bytes (sum of all files for multi-file)
//   - files: list of (relative path, length); empty for single-file
func ParseInfo(infoBytes []byte) (name string, length int64, files []FileEntry, err error) {
	v, e := bencode.DecodeAll(infoBytes)
	if e != nil {
		err = e
		return
	}
	info := bencode.AsDict(v)
	if info == nil {
		err = errors.New("info is not a dict")
		return
	}
	// Prefer name.utf-8 if present.
	if n, ok := info["name.utf-8"].([]byte); ok {
		name = string(n)
	} else if n, ok := info["name"].([]byte); ok {
		name = string(n)
	}
	if list, ok := info["files"].([]any); ok {
		// multi-file
		for _, item := range list {
			f := bencode.AsDict(item)
			if f == nil {
				continue
			}
			fl := bencode.AsInt(f["length"])
			length += fl
			path := readPath(f)
			files = append(files, FileEntry{Path: path, Length: fl})
		}
	} else {
		// single-file
		length = bencode.AsInt(info["length"])
	}
	return
}

// FileEntry is one file in a multi-file torrent.
type FileEntry struct {
	Path   string // joined with "/"
	Length int64
}

func readPath(f map[string]any) string {
	tryKeys := []string{"path.utf-8", "path"}
	for _, k := range tryKeys {
		if list, ok := f[k].([]any); ok {
			parts := make([][]byte, 0, len(list))
			for _, p := range list {
				if pb, ok := p.([]byte); ok {
					parts = append(parts, pb)
				}
			}
			return string(bytes.Join(parts, []byte("/")))
		}
	}
	return ""
}
