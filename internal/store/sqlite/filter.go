package sqlite

import (
	"encoding/json"
	"sort"
	"strings"

	"kassette/internal/jsonpath"
	"kassette/internal/store"
)

// Above this many seq ranges, the filter uses json_each instead of an OR
// chain (SQLite limits expression depth).
const maxInlineRanges = 200

// mergeRanges sorts and merges overlapping or adjacent ranges.
func mergeRanges(rs [][2]int64) [][2]int64 {
	if len(rs) < 2 {
		return rs
	}
	out := append([][2]int64(nil), rs...)
	sort.Slice(out, func(i, j int) bool { return out[i][0] < out[j][0] })
	merged := out[:1]
	for _, r := range out[1:] {
		last := &merged[len(merged)-1]
		if r[0] <= last[1]+1 {
			if r[1] > last[1] {
				last[1] = r[1]
			}
			continue
		}
		merged = append(merged, r)
	}
	return merged
}

// prefixUpper returns the smallest byte string greater than every string
// with prefix p, or nil when there is none (p is all 0xff).
func prefixUpper(p []byte) []byte {
	hi := append([]byte(nil), p...)
	for i := len(hi) - 1; i >= 0; i-- {
		if hi[i] < 0xff {
			hi[i]++
			return hi[:i+1]
		}
	}
	return nil
}

// filterSQL renders f as a SQL condition on the messages table (no tape_id
// condition). The filter must have been validated.
func filterSQL(f store.MessageFilter) (string, []any) {
	var conds []string
	var args []any
	if len(f.Topics) > 0 {
		conds = append(conds, "topic IN ("+strings.TrimSuffix(strings.Repeat("?,", len(f.Topics)), ",")+")")
		for _, t := range f.Topics {
			args = append(args, t)
		}
	}
	if f.Partition != nil {
		conds = append(conds, "partition = ?")
		args = append(args, *f.Partition)
	}
	if f.Key != "" {
		k := []byte(f.Key)
		switch f.KeyMode {
		case store.KeyPrefix:
			// Keys are BLOBs compared bytewise, so a prefix is a range the
			// key index can serve.
			conds = append(conds, "key >= ?")
			args = append(args, k)
			if hi := prefixUpper(k); hi != nil {
				conds = append(conds, "key < ?")
				args = append(args, hi)
			}
		case store.KeyContains:
			conds = append(conds, "instr(key, ?) > 0")
			args = append(args, k)
		default:
			conds = append(conds, "key = ?")
			args = append(args, k)
		}
	}
	if f.FromMs > 0 {
		conds = append(conds, "timestamp_ms >= ?")
		args = append(args, f.FromMs)
	}
	if f.ToMs > 0 {
		conds = append(conds, "timestamp_ms < ?")
		args = append(args, f.ToMs)
	}
	if f.Text != "" {
		conds = append(conds, "instr(lower(CAST(value AS TEXT)), lower(?)) > 0")
		args = append(args, f.Text)
	}
	if f.JSONPath != "" {
		p, _ := jsonpath.Parse(f.JSONPath)
		// CAST: SQLite treats BLOB arguments of json functions as JSONB.
		// CASE guards json_extract against values that are not JSON.
		const v = "CAST(value AS TEXT)"
		if f.JSONEq == nil {
			conds = append(conds, "(CASE WHEN json_valid("+v+") THEN json_type("+v+", ?) END) IS NOT NULL")
			args = append(args, p.SQLite())
		} else {
			conds = append(conds, "(CASE WHEN json_valid("+v+") THEN (CASE json_type("+v+", ?) "+
				"WHEN 'true' THEN 'true' WHEN 'false' THEN 'false' WHEN 'null' THEN 'null' "+
				"ELSE CAST(json_extract("+v+", ?) AS TEXT) END) END) = ?")
			args = append(args, p.SQLite(), p.SQLite(), *f.JSONEq)
		}
	}
	if rs := mergeRanges(f.SeqRanges); len(rs) > 0 {
		if len(rs) <= maxInlineRanges {
			parts := make([]string, len(rs))
			for i, r := range rs {
				parts[i] = "seq BETWEEN ? AND ?"
				args = append(args, r[0], r[1])
			}
			conds = append(conds, "("+strings.Join(parts, " OR ")+")")
		} else {
			b, _ := json.Marshal(rs)
			conds = append(conds, "EXISTS (SELECT 1 FROM json_each(?) r WHERE seq BETWEEN r.value->>0 AND r.value->>1)")
			args = append(args, string(b))
		}
	}
	if len(conds) == 0 {
		return "1", nil
	}
	return strings.Join(conds, " AND "), args
}

// partsSQL renders mixtape parts as one condition: per tape, the union of
// its parts' filters.
func partsSQL(parts []store.MixtapePart) (string, []any) {
	byTape := map[int64][]store.MessageFilter{}
	var order []int64
	for _, p := range parts {
		if _, ok := byTape[p.TapeID]; !ok {
			order = append(order, p.TapeID)
		}
		byTape[p.TapeID] = append(byTape[p.TapeID], p.Filter)
	}
	if len(order) == 0 {
		return "0", nil
	}
	var tapeConds []string
	var args []any
	for _, id := range order {
		var ors []string
		tapeArgs := []any{id}
		matchAll := false
		for _, f := range byTape[id] {
			c, a := filterSQL(f)
			if c == "1" {
				matchAll = true
				break
			}
			ors = append(ors, "("+c+")")
			tapeArgs = append(tapeArgs, a...)
		}
		if matchAll {
			tapeConds = append(tapeConds, "(tape_id = ?)")
			args = append(args, id)
			continue
		}
		tapeConds = append(tapeConds, "(tape_id = ? AND ("+strings.Join(ors, " OR ")+"))")
		args = append(args, tapeArgs...)
	}
	return "(" + strings.Join(tapeConds, " OR ") + ")", args
}
