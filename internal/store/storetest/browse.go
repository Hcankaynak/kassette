package storetest

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"kassette/internal/store"
)

// seedBrowse creates a complete tape with 100 messages:
// seq i: topic "a" (even i) / "b" (odd), partition i%3, ts 1000+i*10,
// key "user-<i%10>" (null for i%25==0), value JSON {"i":i,"kind":"x|y","nested":{"ok":true}}
// except every 20th value, which is not JSON.
func seedBrowse(t *testing.T, s store.Store, name string) store.Tape {
	ctx := context.Background()
	tp, err := s.Tapes().Create(ctx, store.Tape{Name: name})
	if err != nil {
		t.Fatal(err)
	}
	w, _ := s.Tapes().NewWriter(ctx, tp.ID, []store.TapeTopic{{Topic: "a", Partitions: 3}, {Topic: "b", Partitions: 3}})
	var ms []store.Message
	for i := 0; i < 100; i++ {
		m := store.Message{Topic: "a", Partition: int32(i % 3), Offset: int64(i), TimestampMs: int64(1000 + i*10),
			Key: []byte(fmt.Sprintf("user-%d", i%10))}
		if i%2 == 1 {
			m.Topic = "b"
		}
		if i%25 == 0 {
			m.Key = nil
		}
		kind := "x"
		if i%4 == 0 {
			kind = "Y-Kind"
		}
		m.Value = []byte(fmt.Sprintf(`{"i":%d,"kind":%q,"nested":{"ok":true,"price":1.5}}`, i, kind))
		if i%20 == 0 {
			m.Value = []byte("plain text NOT json")
		}
		ms = append(ms, m)
	}
	if err := w.Append(ctx, ms); err != nil {
		t.Fatal(err)
	}
	tp, err = w.Close(ctx, store.TapeComplete)
	if err != nil {
		t.Fatal(err)
	}
	return tp
}

func p32(v int32) *int32      { return &v }
func sp(v string) *string     { return &v }
func rng(a, b int64) [2]int64 { return [2]int64{a, b} }

func testBrowse(t *testing.T, s store.Store) {
	ctx := context.Background()
	tp := seedBrowse(t, s, "browse")
	repo := s.Tapes()

	cases := []struct {
		name string
		f    store.MessageFilter
		want int64
	}{
		{"all", store.MessageFilter{}, 100},
		{"topic", store.MessageFilter{Topics: []string{"a"}}, 50},
		{"two topics", store.MessageFilter{Topics: []string{"a", "b"}}, 100},
		{"partition", store.MessageFilter{Partition: p32(0)}, 34},
		{"key exact", store.MessageFilter{Key: "user-3"}, 10},
		{"key prefix", store.MessageFilter{Key: "user-", KeyMode: store.KeyPrefix}, 96},
		{"key contains", store.MessageFilter{Key: "r-7", KeyMode: store.KeyContains}, 10},
		{"time range", store.MessageFilter{FromMs: 1100, ToMs: 1200}, 10},
		{"text ci", store.MessageFilter{Text: "y-kind"}, 20},
		{"text non-json", store.MessageFilter{Text: "not JSON"}, 5},
		{"jsonpath exists", store.MessageFilter{JSONPath: "$.nested.ok"}, 95},
		{"jsonpath string", store.MessageFilter{JSONPath: "kind", JSONEq: sp("x")}, 75},
		{"jsonpath number", store.MessageFilter{JSONPath: "$.i", JSONEq: sp("42")}, 1},
		{"jsonpath real", store.MessageFilter{JSONPath: "$.nested.price", JSONEq: sp("1.5")}, 95},
		{"jsonpath bool", store.MessageFilter{JSONPath: "$.nested.ok", JSONEq: sp("true")}, 95},
		{"jsonpath missing", store.MessageFilter{JSONPath: "$.nope"}, 0},
		{"seq ranges", store.MessageFilter{SeqRanges: [][2]int64{rng(0, 4), rng(3, 9), rng(50, 50)}}, 11},
		{"combined", store.MessageFilter{Topics: []string{"a"}, Partition: p32(1), FromMs: 1000, ToMs: 1500}, 8}, // i = 4,10,...,46
	}
	for _, c := range cases {
		n, err := repo.CountMessages(ctx, tp.ID, c.f)
		if err != nil || n != c.want {
			t.Errorf("%s: count %d, want %d (%v)", c.name, n, c.want, err)
		}
		ms, err := repo.Messages(ctx, tp.ID, store.MessageQuery{AfterSeq: -1, Limit: 1000, Filter: c.f})
		if err != nil || int64(len(ms)) != c.want {
			t.Errorf("%s: list %d, want %d (%v)", c.name, len(ms), c.want, err)
		}
	}

	// Many seq ranges switch to the json_each form.
	var many [][2]int64
	for i := int64(0); i < 300; i += 2 {
		many = append(many, rng(i, i))
	}
	if n, err := repo.CountMessages(ctx, tp.ID, store.MessageFilter{SeqRanges: many}); err != nil || n != 50 {
		t.Errorf("many ranges: %d %v", n, err)
	}

	// Keyset pagination with a filter.
	var seen []int64
	after := int64(-1)
	for {
		page, err := repo.Messages(ctx, tp.ID, store.MessageQuery{AfterSeq: after, Limit: 7, Filter: store.MessageFilter{Topics: []string{"b"}}})
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		for _, m := range page {
			seen = append(seen, m.Seq)
		}
		after = page[len(page)-1].Seq
	}
	if len(seen) != 50 || seen[0] != 1 || seen[49] != 99 {
		t.Fatalf("paging: %d items, %v…", len(seen), seen[:3])
	}

	var ve *store.ValidationError
	for _, bad := range []store.MessageFilter{
		{JSONPath: "$..x"}, {JSONEq: sp("1")}, {FromMs: 5, ToMs: 5}, {KeyMode: "regex", Key: "x"}, {SeqRanges: [][2]int64{rng(5, 1)}},
	} {
		if _, err := repo.CountMessages(ctx, tp.ID, bad); !errors.As(err, &ve) {
			t.Errorf("filter %+v accepted (%v)", bad, err)
		}
	}

	// Prefix matching is bytewise, including 0xff edges and null keys.
	edge, _ := repo.Create(ctx, store.Tape{Name: "edge-keys"})
	ew, _ := repo.NewWriter(ctx, edge.ID, nil)
	var em []store.Message
	for _, k := range [][]byte{[]byte("a\xff"), []byte("a\xff\x01"), []byte("a\xfe"), []byte("b"), {0xff}, {0xff, 0x00}, nil, {}} {
		em = append(em, store.Message{Topic: "t", Key: k, Value: []byte("v")})
	}
	if err := ew.Append(ctx, em); err != nil {
		t.Fatal(err)
	}
	ew.Close(ctx, store.TapeComplete)
	for prefix, want := range map[string]int64{"a\xff": 2, "a": 3, "\xff": 2, "\xff\x00": 1, "c": 0} {
		if n, err := repo.CountMessages(ctx, edge.ID, store.MessageFilter{Key: prefix, KeyMode: store.KeyPrefix}); err != nil || n != want {
			t.Errorf("prefix %q: %d, want %d (%v)", prefix, n, want, err)
		}
	}

	m, err := repo.GetMessage(ctx, tp.ID, 42)
	if err != nil || m.Seq != 42 || m.TapeID != tp.ID || string(m.Key) != "user-2" {
		t.Fatalf("get: %+v %v", m, err)
	}
	if _, err := repo.GetMessage(ctx, tp.ID, 1000); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing message: %v", err)
	}
}

func testTapeMaintenance(t *testing.T, s store.Store) {
	ctx := context.Background()
	repo := s.Tapes()
	tp := seedBrowse(t, s, "orig")

	name, desc, tags := "renamed", "  about  ", []string{"x", "x", " y"}
	u, err := repo.Update(ctx, tp.ID, store.TapeUpdate{Name: &name, Description: &desc, Tags: &tags})
	if err != nil || u.Name != "renamed" || u.Description != "about" || len(u.Tags) != 2 || u.RecordCount != 100 {
		t.Fatalf("update: %+v %v", u, err)
	}
	empty := " "
	if _, err := repo.Update(ctx, tp.ID, store.TapeUpdate{Name: &empty}); err == nil {
		t.Fatal("empty name accepted")
	}

	dup, err := repo.Duplicate(ctx, tp.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	if dup.Name != "renamed (copy)" || dup.Kind != store.KindDuplicate || dup.ParentTapeID != tp.ID ||
		dup.RecordCount != 100 || len(dup.Topics) != 2 || dup.TsMinMs != 1000 || dup.Status != store.TapeComplete {
		t.Fatalf("duplicate: %+v", dup)
	}
	a, _ := repo.GetMessage(ctx, tp.ID, 7)
	b, _ := repo.GetMessage(ctx, dup.ID, 7)
	if string(a.Value) != string(b.Value) || a.Offset != b.Offset {
		t.Fatal("duplicate messages differ")
	}

	// Edits go to a companion tape; the source is unchanged.
	newVal := []byte(`{"i":7,"edited":true}`)
	edits, em, err := repo.SaveEdit(ctx, tp.ID, 7, store.EditedMessage{Key: []byte("k"), Value: newVal,
		Headers: []store.Header{{Key: "x-edited", Value: []byte("1")}}})
	if err != nil {
		t.Fatal(err)
	}
	if edits.Kind != store.KindEdited || edits.ParentTapeID != tp.ID || edits.Name != "renamed (edits)" || edits.RecordCount != 1 {
		t.Fatalf("edits tape: %+v", edits)
	}
	if em.Topic != a.Topic || em.TimestampMs != a.TimestampMs || em.Seq != 0 || string(em.Value) != string(newVal) {
		t.Fatalf("edited message: %+v", em)
	}
	if src, _ := repo.GetMessage(ctx, tp.ID, 7); string(src.Value) != string(a.Value) {
		t.Fatal("source tape changed")
	}
	edits2, em2, err := repo.SaveEdit(ctx, tp.ID, 8, store.EditedMessage{Value: nil})
	if err != nil || edits2.ID != edits.ID || em2.Seq != 1 || em2.Value != nil || edits2.RecordCount != 2 {
		t.Fatalf("second edit reuses tape: %+v %+v %v", edits2, em2, err)
	}
	// Editing a message of the edits tape appends to the same tape.
	edits3, _, err := repo.SaveEdit(ctx, edits.ID, 0, store.EditedMessage{Value: []byte("again")})
	if err != nil || edits3.ID != edits.ID || edits3.RecordCount != 3 {
		t.Fatalf("edit of edits: %+v %v", edits3, err)
	}

	// Mixtapes and delete protection.
	mx := s.Mixtapes()
	mix, err := mx.Create(ctx, store.Mixtape{Name: "mix", Parts: []store.MixtapePart{
		{TapeID: tp.ID, Filter: store.MessageFilter{SeqRanges: [][2]int64{rng(0, 9)}}},
		{TapeID: tp.ID, Filter: store.MessageFilter{SeqRanges: [][2]int64{rng(5, 14)}}}, // overlaps: union
		{TapeID: dup.ID, Filter: store.MessageFilter{Topics: []string{"a"}, ToMs: 1100}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if mix.RecordCount != 15+5 {
		t.Fatalf("mixtape count %d, want 20", mix.RecordCount)
	}
	msgs, err := mx.Messages(ctx, mix.ID, nil, 100)
	if err != nil || len(msgs) != 20 {
		t.Fatalf("mixtape messages: %d %v", len(msgs), err)
	}
	for i := 1; i < len(msgs); i++ {
		p, c := msgs[i-1], msgs[i]
		if c.TimestampMs < p.TimestampMs || (c.TimestampMs == p.TimestampMs && c.TapeID < p.TapeID) {
			t.Fatalf("mixtape not merged by time at %d", i)
		}
	}
	page1, _ := mx.Messages(ctx, mix.ID, nil, 8)
	last := page1[len(page1)-1]
	page2, _ := mx.Messages(ctx, mix.ID, &store.MixtapeCursor{TimestampMs: last.TimestampMs, TapeID: last.TapeID, Seq: last.Seq}, 100)
	if len(page1)+len(page2) != 20 {
		t.Fatalf("mixtape paging: %d + %d", len(page1), len(page2))
	}

	if _, err := mx.Create(ctx, store.Mixtape{Name: "mix", Parts: mix.Parts}); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("duplicate name: %v", err)
	}
	if _, err := mx.Create(ctx, store.Mixtape{Name: "bad", Parts: []store.MixtapePart{{TapeID: 9999}}}); err == nil {
		t.Fatal("missing tape accepted")
	}
	if _, err := mx.Create(ctx, store.Mixtape{Name: "none"}); err == nil {
		t.Fatal("empty mixtape accepted")
	}

	mix.Name = "mix2"
	mix.Parts = mix.Parts[:1]
	if mix, err = mx.Update(ctx, mix); err != nil || mix.RecordCount != 10 || mix.Name != "mix2" {
		t.Fatalf("update mixtape: %+v %v", mix, err)
	}
	mix.Parts = append(mix.Parts, store.MixtapePart{TapeID: dup.ID})
	mix, _ = mx.Update(ctx, mix)

	// Deleting a used tape needs force; force drops the parts.
	err = repo.Delete(ctx, tp.ID, false)
	var inUse *store.InUseError
	if !errors.As(err, &inUse) || !errors.Is(err, store.ErrConflict) || inUse.By[0] != "mix2" {
		t.Fatalf("delete used tape: %v", err)
	}
	if err := repo.Delete(ctx, tp.ID, true); err != nil {
		t.Fatal(err)
	}
	got, err := mx.Get(ctx, mix.ID)
	if err != nil || len(got.Parts) != 1 || got.Parts[0].TapeID != dup.ID || got.RecordCount != 100 {
		t.Fatalf("mixtape after forced delete: %+v %v", got, err)
	}
	if l, _ := mx.List(ctx); len(l) != 1 || l[0].RecordCount != 100 {
		t.Fatalf("list after recount: %+v", l)
	}
	// The edits tape survives its parent.
	if e, err := repo.Get(ctx, edits.ID); err != nil || e.ParentTapeID != 0 {
		t.Fatalf("edits tape after parent delete: %+v %v", e, err)
	}
	// Last part removed → mixtape removed.
	if err := repo.Delete(ctx, dup.ID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := mx.Get(ctx, mix.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("empty mixtape kept: %v", err)
	}

	// Recording tapes cannot be deleted or duplicated.
	rec, _ := repo.Create(ctx, store.Tape{Name: "live"})
	if err := repo.Delete(ctx, rec.ID, true); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("delete recording: %v", err)
	}
	if _, err := repo.Duplicate(ctx, rec.ID, ""); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("duplicate recording: %v", err)
	}
}
