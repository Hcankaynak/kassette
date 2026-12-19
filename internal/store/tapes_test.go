package store

import (
	"bytes"
	"testing"
)

func TestHeadersRoundTrip(t *testing.T) {
	cases := [][]Header{
		nil,
		{{Key: "a", Value: []byte("1")}},
		{{Key: "", Value: nil}, {Key: "e", Value: []byte{}}, {Key: "bin", Value: []byte{0, 0xff}}},
		{{Key: "dup", Value: []byte("1")}, {Key: "dup", Value: []byte("2")}},
	}
	for i, hs := range cases {
		got, err := DecodeHeaders(EncodeHeaders(hs))
		if err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
		if len(got) != len(hs) {
			t.Fatalf("case %d: len %d != %d", i, len(got), len(hs))
		}
		for j := range hs {
			if got[j].Key != hs[j].Key || !bytes.Equal(got[j].Value, hs[j].Value) || (got[j].Value == nil) != (hs[j].Value == nil) {
				t.Fatalf("case %d/%d: got %+v want %+v", i, j, got[j], hs[j])
			}
		}
	}
}

func TestHeadersCorrupt(t *testing.T) {
	good := EncodeHeaders([]Header{{Key: "abc", Value: []byte("defg")}})
	for i := 1; i < len(good); i++ {
		if _, err := DecodeHeaders(good[:i]); err == nil {
			t.Fatalf("truncated at %d accepted", i)
		}
	}
	if _, err := DecodeHeaders(append(good, 0)); err == nil {
		t.Fatal("trailing bytes accepted")
	}
	if _, err := DecodeHeaders([]byte{0xff, 0xff, 0xff, 0xff, 0x0f}); err == nil {
		t.Fatal("huge count accepted")
	}
}
