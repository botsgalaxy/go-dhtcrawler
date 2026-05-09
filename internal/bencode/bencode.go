// Package bencode implements BitTorrent bencode encoding/decoding.
//
// Bencode supports four types:
//
//	int      -> i<digits>e
//	string   -> <length>:<bytes>
//	list     -> l<elements>e
//	dict     -> d<key1><val1>...e   (keys are byte-strings, sorted)
package bencode

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"strconv"
)

// Decoded values are one of: int64, []byte, []any, map[string]any.
// We use []byte for strings because torrent metadata contains raw bytes
// that aren't always valid UTF-8.

// Decode parses a bencoded value from b. It returns the value and the
// number of bytes consumed.
func Decode(b []byte) (any, int, error) {
	d := &decoder{buf: b}
	v, err := d.decode()
	if err != nil {
		return nil, 0, err
	}
	return v, d.pos, nil
}

// DecodeAll parses a bencoded value and requires that the entire input
// be consumed.
func DecodeAll(b []byte) (any, error) {
	v, n, err := Decode(b)
	if err != nil {
		return nil, err
	}
	if n != len(b) {
		return nil, fmt.Errorf("bencode: %d trailing bytes", len(b)-n)
	}
	return v, nil
}

type decoder struct {
	buf []byte
	pos int
}

func (d *decoder) decode() (any, error) {
	if d.pos >= len(d.buf) {
		return nil, errors.New("bencode: unexpected EOF")
	}
	switch c := d.buf[d.pos]; {
	case c == 'i':
		return d.decodeInt()
	case c == 'l':
		return d.decodeList()
	case c == 'd':
		return d.decodeDict()
	case c >= '0' && c <= '9':
		return d.decodeString()
	default:
		return nil, fmt.Errorf("bencode: unexpected byte %q at %d", c, d.pos)
	}
}

func (d *decoder) decodeInt() (int64, error) {
	d.pos++ // consume 'i'
	end := bytes.IndexByte(d.buf[d.pos:], 'e')
	if end < 0 {
		return 0, errors.New("bencode: unterminated int")
	}
	s := string(d.buf[d.pos : d.pos+end])
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("bencode: bad int %q: %w", s, err)
	}
	d.pos += end + 1
	return n, nil
}

func (d *decoder) decodeString() ([]byte, error) {
	colon := bytes.IndexByte(d.buf[d.pos:], ':')
	if colon < 0 {
		return nil, errors.New("bencode: string missing ':'")
	}
	lenStr := string(d.buf[d.pos : d.pos+colon])
	n, err := strconv.Atoi(lenStr)
	if err != nil || n < 0 {
		return nil, fmt.Errorf("bencode: bad string length %q", lenStr)
	}
	start := d.pos + colon + 1
	if start+n > len(d.buf) {
		return nil, errors.New("bencode: string truncated")
	}
	out := make([]byte, n)
	copy(out, d.buf[start:start+n])
	d.pos = start + n
	return out, nil
}

func (d *decoder) decodeList() ([]any, error) {
	d.pos++ // consume 'l'
	out := []any{}
	for {
		if d.pos >= len(d.buf) {
			return nil, errors.New("bencode: unterminated list")
		}
		if d.buf[d.pos] == 'e' {
			d.pos++
			return out, nil
		}
		v, err := d.decode()
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
}

func (d *decoder) decodeDict() (map[string]any, error) {
	d.pos++ // consume 'd'
	out := map[string]any{}
	for {
		if d.pos >= len(d.buf) {
			return nil, errors.New("bencode: unterminated dict")
		}
		if d.buf[d.pos] == 'e' {
			d.pos++
			return out, nil
		}
		key, err := d.decodeString()
		if err != nil {
			return nil, fmt.Errorf("bencode: dict key: %w", err)
		}
		val, err := d.decode()
		if err != nil {
			return nil, fmt.Errorf("bencode: dict value: %w", err)
		}
		out[string(key)] = val
	}
}

// Encode writes a bencoded representation of v to a byte slice.
// v may contain: int, int64, string, []byte, []any, map[string]any.
func Encode(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := encode(&buf, v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encode(buf *bytes.Buffer, v any) error {
	switch x := v.(type) {
	case int:
		fmt.Fprintf(buf, "i%de", x)
	case int64:
		fmt.Fprintf(buf, "i%de", x)
	case string:
		fmt.Fprintf(buf, "%d:", len(x))
		buf.WriteString(x)
	case []byte:
		fmt.Fprintf(buf, "%d:", len(x))
		buf.Write(x)
	case []any:
		buf.WriteByte('l')
		for _, e := range x {
			if err := encode(buf, e); err != nil {
				return err
			}
		}
		buf.WriteByte('e')
	case map[string]any:
		buf.WriteByte('d')
		// keys must be sorted as raw byte strings
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			fmt.Fprintf(buf, "%d:%s", len(k), k)
			if err := encode(buf, x[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('e')
	default:
		return fmt.Errorf("bencode: cannot encode %T", v)
	}
	return nil
}

// AsString coerces a decoded value to a Go string. Returns "" if not a string.
func AsString(v any) string {
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return ""
}

// AsInt coerces a decoded value to int64. Returns 0 if not an int.
func AsInt(v any) int64 {
	if n, ok := v.(int64); ok {
		return n
	}
	return 0
}

// AsDict coerces a decoded value to a dictionary.
func AsDict(v any) map[string]any {
	if d, ok := v.(map[string]any); ok {
		return d
	}
	return nil
}

// AsList coerces a decoded value to a list.
func AsList(v any) []any {
	if l, ok := v.([]any); ok {
		return l
	}
	return nil
}
