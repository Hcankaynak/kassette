package storetest

import (
	"context"
	"testing"

	"kassette/internal/store"
)

// testStreams covers the play-source readers: per (tape, topic, partition)
// streams of a set of mixtape parts, read in seq order.
func testStreams(t *testing.T, s store.Store) {
	ctx := context.Background()
	tp := seedBrowse(t, s, "streams") // i = 0..99: topic a (even) / b (odd), partition i%3, ts 1000+10i
	other := seedBrowse(t, s, "other")
	mx := s.Mixtapes()

	whole := []store.MixtapePart{{TapeID: tp.ID}}
	ss, err := mx.Streams(ctx, whole)
	if err != nil {
		t.Fatal(err)
	}
	if len(ss) != 6 {
		t.Fatalf("want 6 streams, got %+v", ss)
	}
	var total int64
	for i, st := range ss {
		total += st.Count
		if i > 0 {
			p := ss[i-1]
			if p.Topic > st.Topic || (p.Topic == st.Topic && p.Partition >= st.Partition) {
				t.Fatalf("streams not sorted: %+v then %+v", p, st)
			}
		}
	}
	a0 := ss[0]
	if total != 100 || a0.Topic != "a" || a0.Partition != 0 || a0.Count != 17 || a0.TsMinMs != 1000 || a0.TsMaxMs != 1960 {
		t.Fatalf("stream a/0: %+v (total %d)", a0, total)
	}

	// Paging one stream: seq order, only its partition, cursor exclusive.
	var got []store.Message
	after := int64(-1)
	for {
		page, err := mx.StreamMessages(ctx, whole, a0.StreamKey, after, 5)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		got = append(got, page...)
		after = page[len(page)-1].Seq
	}
	if len(got) != 17 {
		t.Fatalf("paged %d messages, want 17", len(got))
	}
	for i, m := range got {
		if m.Topic != "a" || m.Partition != 0 || m.TapeID != tp.ID || (i > 0 && m.Seq <= got[i-1].Seq) {
			t.Fatalf("message %d out of stream or order: %+v", i, m)
		}
	}

	// Overlapping parts are a union; another tape's filters do not leak.
	parts := []store.MixtapePart{
		{TapeID: tp.ID, Filter: store.MessageFilter{Topics: []string{"a"}}},
		{TapeID: tp.ID, Filter: store.MessageFilter{Key: "user-3"}},
		{TapeID: tp.ID, Filter: store.MessageFilter{Topics: []string{"a"}, Partition: p32(0)}}, // inside the first
		{TapeID: other.ID, Filter: store.MessageFilter{Topics: []string{"b"}}},
	}
	ss, err = mx.Streams(ctx, parts)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[int64]int64{}
	var bKey3 store.StreamKey
	for _, st := range ss {
		counts[st.TapeID] += st.Count
		if st.TapeID == tp.ID && st.Topic == "b" && bKey3.Topic == "" {
			bKey3 = st.StreamKey
		}
	}
	n, _ := mx.Count(ctx, parts)
	if counts[tp.ID] != 60 || counts[other.ID] != 50 || n != 110 {
		t.Fatalf("union counts: %v, Count %d", counts, n)
	}
	msgs, err := mx.StreamMessages(ctx, parts, bKey3, -1, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range msgs {
		if string(m.Key) != "user-3" {
			t.Fatalf("stream %+v leaked a message outside its tape's parts: key %q", bKey3, m.Key)
		}
	}
	if len(msgs) == 0 {
		t.Fatal("empty b stream")
	}
	if ss, err := mx.Streams(ctx, nil); err != nil || len(ss) != 0 {
		t.Fatalf("no parts: %v %v", ss, err)
	}
}
