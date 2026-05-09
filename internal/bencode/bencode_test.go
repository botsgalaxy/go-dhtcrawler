package bencode

import (
	"bytes"
	"testing"
)

func TestRoundtrip(t *testing.T) {
	cases := []struct {
		name string
		in   any
		enc  string
	}{
		{"int", int64(42), "i42e"},
		{"neg int", int64(-7), "i-7e"},
		{"zero", int64(0), "i0e"},
		{"string", "spam", "4:spam"},
		{"empty string", "", "0:"},
		{"empty list", []any{}, "le"},
		{"list", []any{int64(1), int64(2), "x"}, "li1ei2e1:xe"},
		{"empty dict", map[string]any{}, "de"},
		{"dict sorted keys", map[string]any{"b": int64(2), "a": int64(1)}, "d1:ai1e1:bi2ee"},
		{"nested", map[string]any{
			"name":  "spam",
			"items": []any{int64(1), int64(2)},
		}, "d5:itemsli1ei2ee4:name4:spame"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := Encode(c.in)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != c.enc {
				t.Fatalf("encode: got %q want %q", got, c.enc)
			}
			dec, err := DecodeAll(got)
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			// strings round-trip as []byte
			normalized := normalize(dec)
			normalizedIn := normalize(c.in)
			if !equal(normalized, normalizedIn) {
				t.Fatalf("decode: got %#v want %#v", normalized, normalizedIn)
			}
		})
	}
}

// normalize converts string -> []byte recursively for comparison.
func normalize(v any) any {
	switch x := v.(type) {
	case string:
		return []byte(x)
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = normalize(e)
		}
		return out
	case map[string]any:
		out := map[string]any{}
		for k, e := range x {
			out[k] = normalize(e)
		}
		return out
	}
	return v
}

func equal(a, b any) bool {
	switch x := a.(type) {
	case int64:
		y, ok := b.(int64)
		return ok && x == y
	case []byte:
		y, ok := b.([]byte)
		return ok && bytes.Equal(x, y)
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !equal(x[i], y[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for k, v := range x {
			if !equal(v, y[k]) {
				return false
			}
		}
		return true
	}
	return false
}

func TestDecodeTorrent(t *testing.T) {
	// Minimal single-file torrent info dict
	enc := "d4:infod6:lengthi1024e4:name8:test.txt12:piece lengthi16384e6:pieces20:" +
		"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00ee"
	v, err := DecodeAll([]byte(enc))
	if err != nil {
		t.Fatal(err)
	}
	d := AsDict(v)
	info := AsDict(d["info"])
	if AsString(info["name"]) != "test.txt" {
		t.Errorf("name: got %q", AsString(info["name"]))
	}
	if AsInt(info["length"]) != 1024 {
		t.Errorf("length: got %d", AsInt(info["length"]))
	}
}
