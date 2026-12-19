package jsonpath

import (
	"encoding/json"
	"testing"
)

func TestParseAndRender(t *testing.T) {
	cases := []struct{ in, canon, sqlite string }{
		{"$", "$", "$"},
		{"$.a.b", "$.a.b", "$.a.b"},
		{"a.b", "$.a.b", "$.a.b"},
		{"$.items[0].id", "$.items[0].id", "$.items[0].id"},
		{`$["odd key"].x`, `$["odd key"].x`, `$."odd key".x`},
		{`$['q"uote']`, `$["q\"uote"]`, `$."q""uote"`},
		{"[2]", "$[2]", "$[2]"},
		{"$.trace-id", `$["trace-id"]`, `$."trace-id"`},
	}
	for _, c := range cases {
		p, err := Parse(c.in)
		if err != nil {
			t.Fatalf("%s: %v", c.in, err)
		}
		if p.String() != c.canon || p.SQLite() != c.sqlite {
			t.Errorf("%s: got %s / %s, want %s / %s", c.in, p.String(), p.SQLite(), c.canon, c.sqlite)
		}
	}
	for _, bad := range []string{"", "$.", "$..a", "$[", "$[-1]", "$[x]", `$["open`, "$.a b", "$*"} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestGet(t *testing.T) {
	var doc any
	json.Unmarshal([]byte(`{"a":{"b":[1,{"c":"x"}]},"n":null,"odd key":true}`), &doc)
	get := func(s string) (any, bool) {
		p, err := Parse(s)
		if err != nil {
			t.Fatal(err)
		}
		return p.Get(doc)
	}
	if v, ok := get("$.a.b[1].c"); !ok || v != "x" {
		t.Fatalf("got %v %v", v, ok)
	}
	if v, ok := get("$.n"); !ok || v != nil {
		t.Fatal("null should exist")
	}
	if _, ok := get(`$["odd key"]`); !ok {
		t.Fatal("quoted key")
	}
	for _, missing := range []string{"$.x", "$.a.b[5]", "$.a.b.c", "$.a[0]"} {
		if _, ok := get(missing); ok {
			t.Errorf("%s should not exist", missing)
		}
	}
}
