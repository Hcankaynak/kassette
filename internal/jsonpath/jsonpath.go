// Package jsonpath implements the small JSONPath subset Kassette uses for
// filters and mutation rules: $.a.b, $.items[0].id, $["odd key"].x.
// No wildcards, filters, slices or recursive descent.
package jsonpath

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// Segment is one step: a field name or an array index.
type Segment struct {
	Field   string
	Index   int
	IsIndex bool
}

// Path is a parsed path. The zero Path ($) is the root.
type Path []Segment

func isIdent(r byte) bool {
	return r == '_' || r == '-' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
}

// Parse parses a path. A leading "$" is optional ("a.b" == "$.a.b").
func Parse(s string) (Path, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, errors.New("empty path")
	}
	if s[0] != '$' {
		if s[0] == '[' {
			s = "$" + s
		} else {
			s = "$." + s
		}
	}
	p := Path{}
	i := 1
	for i < len(s) {
		switch s[i] {
		case '.':
			i++
			start := i
			for i < len(s) && isIdent(s[i]) {
				i++
			}
			if start == i {
				return nil, fmt.Errorf("expected a field name at position %d", start)
			}
			p = append(p, Segment{Field: s[start:i]})
		case '[':
			i++
			if i < len(s) && (s[i] == '"' || s[i] == '\'') {
				q := s[i]
				i++
				var b strings.Builder
				for i < len(s) && s[i] != q {
					if s[i] == '\\' && i+1 < len(s) {
						i++
					}
					b.WriteByte(s[i])
					i++
				}
				if i >= len(s) {
					return nil, errors.New("unterminated quoted field")
				}
				i++ // closing quote
				if i >= len(s) || s[i] != ']' {
					return nil, fmt.Errorf("expected ] at position %d", i)
				}
				i++
				p = append(p, Segment{Field: b.String()})
				continue
			}
			start := i
			for i < len(s) && s[i] >= '0' && s[i] <= '9' {
				i++
			}
			if start == i || i >= len(s) || s[i] != ']' {
				return nil, fmt.Errorf("expected a non-negative index or quoted field at position %d", start)
			}
			n, err := strconv.Atoi(s[start:i])
			if err != nil {
				return nil, err
			}
			i++
			p = append(p, Segment{Index: n, IsIndex: true})
		default:
			return nil, fmt.Errorf("unexpected %q at position %d", s[i], i)
		}
	}
	return p, nil
}

// String renders the canonical form ($.a[0]["odd key"]).
func (p Path) String() string {
	var b strings.Builder
	b.WriteByte('$')
	for _, s := range p {
		switch {
		case s.IsIndex:
			fmt.Fprintf(&b, "[%d]", s.Index)
		case simpleField(s.Field):
			b.WriteString("." + s.Field)
		default:
			b.WriteString("[" + strconv.Quote(s.Field) + "]")
		}
	}
	return b.String()
}

// SQLite renders the path in SQLite json_extract syntax ($.a[0]."odd key").
func (p Path) SQLite() string {
	var b strings.Builder
	b.WriteByte('$')
	for _, s := range p {
		switch {
		case s.IsIndex:
			fmt.Fprintf(&b, "[%d]", s.Index)
		case simpleField(s.Field):
			b.WriteString("." + s.Field)
		default:
			b.WriteString(`."` + strings.ReplaceAll(s.Field, `"`, `""`) + `"`)
		}
	}
	return b.String()
}

func simpleField(f string) bool {
	if f == "" {
		return false
	}
	for i := 0; i < len(f); i++ {
		if !isIdent(f[i]) || f[i] == '-' {
			return false
		}
	}
	return true
}

// Get returns the value at p in a decoded JSON document (as produced by
// encoding/json into any) and whether it exists.
func (p Path) Get(doc any) (any, bool) {
	cur := doc
	for _, s := range p {
		if s.IsIndex {
			arr, ok := cur.([]any)
			if !ok || s.Index >= len(arr) {
				return nil, false
			}
			cur = arr[s.Index]
			continue
		}
		obj, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		if cur, ok = obj[s.Field]; !ok {
			return nil, false
		}
	}
	return cur, true
}
