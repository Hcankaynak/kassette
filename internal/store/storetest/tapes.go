package storetest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"kassette/internal/store"
)

func testTapes(t *testing.T, s store.Store) {
	ctx := context.Background()
	repo := s.Tapes()

	if _, err := repo.Create(ctx, store.Tape{Name: "  "}); err == nil {
		t.Fatal("empty name accepted")
	}
	tp, err := repo.Create(ctx, store.Tape{Name: " gw capture ", Tags: []string{"a", " a", "b", ""}})
	if err != nil {
		t.Fatal(err)
	}
	if tp.Name != "gw capture" || tp.Status != store.TapeRecording || len(tp.Tags) != 2 {
		t.Fatalf("not normalized: %+v", tp)
	}

	w, err := repo.NewWriter(ctx, tp.ID, []store.TapeTopic{{Topic: "orders", Partitions: 6}, {Topic: "quotes", Partitions: 3}})
	if err != nil {
		t.Fatal(err)
	}
	// Topics are visible before any message arrives.
	got, _ := repo.Get(ctx, tp.ID)
	if len(got.Topics) != 2 || got.Topics[0].Partitions != 6 {
		t.Fatalf("topics not seeded: %+v", got.Topics)
	}

	batch1 := []store.Message{
		{Topic: "orders", Partition: 1, Offset: 10, TimestampMs: 2000, Key: []byte("k1"), Value: []byte(`{"a":1}`),
			Headers: []store.Header{{Key: "h", Value: []byte("v")}, {Key: "nullv", Value: nil}, {Key: "empty", Value: []byte{}}}},
		{Topic: "quotes", Partition: 0, Offset: 5, TimestampMs: 1000, Key: nil, Value: nil},           // null key, tombstone
		{Topic: "orders", Partition: 2, Offset: 0, TimestampMs: 3000, Key: []byte{}, Value: []byte{}}, // empty, not null
	}
	if err := w.Append(ctx, batch1); err != nil {
		t.Fatal(err)
	}
	if batch1[2].Seq != 2 {
		t.Fatalf("seq not assigned: %d", batch1[2].Seq)
	}
	bin := []byte{0, 1, 2, 0xff, 0xfe}
	if err := w.Append(ctx, []store.Message{{Topic: "orders", Partition: 0, Offset: 1, TimestampMs: 1500, Key: bin, Value: bin}}); err != nil {
		t.Fatal(err)
	}
	final, err := w.Close(ctx, store.TapeComplete)
	if err != nil {
		t.Fatal(err)
	}
	if final.Status != store.TapeComplete || final.RecordCount != 4 || final.TsMinMs != 1000 || final.TsMaxMs != 3000 {
		t.Fatalf("stats wrong: %+v", final)
	}
	byTopic := map[string]store.TapeTopic{}
	for _, tt := range final.Topics {
		byTopic[tt.Topic] = tt
	}
	if byTopic["orders"].RecordCount != 3 || byTopic["quotes"].RecordCount != 1 || byTopic["orders"].Partitions != 6 {
		t.Fatalf("topic stats wrong: %+v", final.Topics)
	}
	wantSize := int64(2+7) + int64(2+5+5) + int64(5+5) // msg0 key+value+headers ("h"+"v", "nullv", "empty") + binary msg
	if final.SizeBytes != wantSize {
		t.Fatalf("size = %d, want %d", final.SizeBytes, wantSize)
	}
	if err := w.Append(ctx, batch1); err == nil {
		t.Fatal("append after close succeeded")
	}

	msgs, err := repo.Messages(ctx, tp.ID, store.MessageQuery{AfterSeq: -1, Limit: 10})
	if err != nil || len(msgs) != 4 {
		t.Fatalf("messages: %d %v", len(msgs), err)
	}
	m0, m1, m2, m3 := msgs[0], msgs[1], msgs[2], msgs[3]
	if string(m0.Key) != "k1" || len(m0.Headers) != 3 || m0.Headers[1].Value != nil || m0.Headers[2].Value == nil {
		t.Fatalf("headers/null distinction lost: %+v", m0.Headers)
	}
	if m1.Key != nil || m1.Value != nil {
		t.Fatalf("null key/value not preserved: %#v %#v", m1.Key, m1.Value)
	}
	if m2.Key == nil || m2.Value == nil || len(m2.Key) != 0 {
		t.Fatalf("empty key/value became null: %#v %#v", m2.Key, m2.Value)
	}
	if !bytes.Equal(m3.Value, bin) || m3.Offset != 1 || m3.Seq != 3 {
		t.Fatalf("binary not preserved: %+v", m3)
	}
	page, _ := repo.Messages(ctx, tp.ID, store.MessageQuery{AfterSeq: 1, Limit: 1})
	if len(page) != 1 || page[0].Seq != 2 {
		t.Fatalf("paging: %+v", page)
	}

	// A second writer continues the seq.
	w2, _ := repo.NewWriter(ctx, tp.ID, nil)
	more := []store.Message{{Topic: "trades", TimestampMs: 4000, Value: []byte("x")}}
	if err := w2.Append(ctx, more); err != nil || more[0].Seq != 4 {
		t.Fatalf("seq continuation: %v %d", err, more[0].Seq)
	}

	// Listing, filters.
	other, _ := repo.Create(ctx, store.Tape{Name: "other_100%", Description: "nightly", Tags: []string{"soak"}})
	for _, c := range []struct {
		f    store.TapeFilter
		want int
	}{
		{store.TapeFilter{}, 2},
		{store.TapeFilter{Query: "GW"}, 1},
		{store.TapeFilter{Query: "100%"}, 1},
		{store.TapeFilter{Query: "%"}, 1}, // literal %, not wildcard
		{store.TapeFilter{Query: "night"}, 1},
		{store.TapeFilter{Tag: "soak"}, 1},
		{store.TapeFilter{Tag: "zzz"}, 0},
	} {
		l, err := repo.List(ctx, c.f)
		if err != nil || len(l) != c.want {
			t.Fatalf("list %+v: got %d, want %d (%v)", c.f, len(l), c.want, err)
		}
	}
	l, _ := repo.List(ctx, store.TapeFilter{})
	if l[0].ID != other.ID {
		t.Fatal("list not newest first")
	}
	if len(l[1].Topics) != 3 {
		t.Fatalf("list missing topics: %+v", l[1].Topics)
	}

	// Startup recovery.
	if n, err := repo.MarkInterrupted(ctx); err != nil || n != 1 { // "other" is still recording
		t.Fatalf("mark interrupted: %d %v", n, err)
	}
	if o, _ := repo.Get(ctx, other.ID); o.Status != store.TapeIncomplete {
		t.Fatalf("status = %s", o.Status)
	}

	if err := repo.Delete(ctx, tp.ID, false); err != nil {
		t.Fatal(err)
	}
	if left, _ := repo.Messages(ctx, tp.ID, store.MessageQuery{AfterSeq: -1}); len(left) != 0 {
		t.Fatal("messages not deleted with tape")
	}
	if err := repo.Delete(ctx, tp.ID, false); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

func testBigBatch(t *testing.T, s store.Store) {
	ctx := context.Background()
	tp, _ := s.Tapes().Create(ctx, store.Tape{Name: "big"})
	w, _ := s.Tapes().NewWriter(ctx, tp.ID, nil)
	const n = 20000
	batch := make([]store.Message, 0, 5000)
	for i := 0; i < n; i++ {
		batch = append(batch, store.Message{Topic: fmt.Sprintf("t%d", i%3), Partition: int32(i % 4), Offset: int64(i),
			TimestampMs: int64(i), Key: []byte(fmt.Sprint(i)), Value: bytes.Repeat([]byte("x"), 100)})
		if len(batch) == cap(batch) {
			if err := w.Append(ctx, batch); err != nil {
				t.Fatal(err)
			}
			batch = batch[:0]
		}
	}
	final, err := w.Close(ctx, store.TapeComplete)
	if err != nil || final.RecordCount != n {
		t.Fatalf("count %d %v", final.RecordCount, err)
	}
}

func testJobs(t *testing.T, s store.Store) {
	ctx := context.Background()
	r := s.Jobs()
	j, err := r.Create(ctx, store.Job{Type: store.JobRecord, Params: json.RawMessage(`{"x":1}`), ConnectionID: 3, CreatedBy: "admin"})
	if err != nil {
		t.Fatal(err)
	}
	if j.Status != store.JobPending || j.ID == 0 {
		t.Fatalf("%+v", j)
	}
	running, tape := store.JobRunning, int64(42)
	now := j.CreatedAt
	j, err = r.Update(ctx, j.ID, store.JobUpdate{Status: &running, TapeID: &tape, StartedAt: &now})
	if err != nil || j.Status != running || j.TapeID != 42 || j.StartedAt == nil || j.FinishedAt != nil {
		t.Fatalf("update: %+v %v", j, err)
	}
	if string(j.Params) != `{"x":1}` || j.ConnectionID != 3 {
		t.Fatalf("params lost: %+v", j)
	}
	for i := int64(1); i <= 3; i++ {
		if err := r.AddMetric(ctx, j.ID, store.MetricSample{T: 100 + i, Sample: json.RawMessage(fmt.Sprintf(`{"n":%d}`, i))}); err != nil {
			t.Fatal(err)
		}
	}
	r.AddMetric(ctx, j.ID, store.MetricSample{T: 103, Sample: json.RawMessage(`{"n":33}`)}) // overwrite same second
	ms, err := r.Metrics(ctx, j.ID, 101)
	if err != nil || len(ms) != 2 || string(ms[1].Sample) != `{"n":33}` {
		t.Fatalf("metrics: %+v %v", ms, err)
	}

	j2, _ := r.Create(ctx, store.Job{Type: store.JobPlay, CreatedBy: "admin"})
	done := store.JobSucceeded
	r.Update(ctx, j2.ID, store.JobUpdate{Status: &done, FinishedAt: &now, Summary: json.RawMessage(`{"sent":5}`)})

	all, _ := r.List(ctx, store.JobFilter{})
	if len(all) != 2 || all[0].ID != j2.ID {
		t.Fatalf("list order: %+v", all)
	}
	if l, _ := r.List(ctx, store.JobFilter{Type: store.JobRecord}); len(l) != 1 {
		t.Fatal("type filter")
	}
	if l, _ := r.List(ctx, store.JobFilter{Before: j2.ID}); len(l) != 1 || l[0].ID != j.ID {
		t.Fatal("cursor")
	}

	n, err := r.MarkInterrupted(ctx)
	if err != nil || n != 1 {
		t.Fatalf("mark interrupted: %d %v", n, err)
	}
	j, _ = r.Get(ctx, j.ID)
	if j.Status != store.JobInterrupted || j.FinishedAt == nil || j.Error == "" {
		t.Fatalf("not interrupted: %+v", j)
	}
	if j2, _ = r.Get(ctx, j2.ID); j2.Status != store.JobSucceeded || string(j2.Summary) != `{"sent":5}` {
		t.Fatalf("terminal job changed: %+v", j2)
	}
	if _, err := r.Get(ctx, 999); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("want not found")
	}
}
