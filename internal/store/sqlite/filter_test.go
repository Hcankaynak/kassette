package sqlite

import (
	"bytes"
	"testing"
)

func TestPrefixUpper(t *testing.T) {
	cases := []struct{ in, want []byte }{
		{[]byte("abc"), []byte("abd")},
		{[]byte{'a', 0xff}, []byte("b")},
		{[]byte{0xff, 0xff}, nil},
		{[]byte{}, nil},
	}
	for _, c := range cases {
		if got := prefixUpper(c.in); !bytes.Equal(got, c.want) || (got == nil) != (c.want == nil) {
			t.Errorf("%x: got %x want %x", c.in, got, c.want)
		}
	}
}

func TestMergeRanges(t *testing.T) {
	got := mergeRanges([][2]int64{{5, 7}, {1, 2}, {3, 3}, {10, 12}, {11, 20}})
	want := [][2]int64{{1, 3}, {5, 7}, {10, 20}} // 4 is a gap
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("got %v", got)
	}
}
