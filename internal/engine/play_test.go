package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"kassette/internal/store"
	"kassette/internal/store/sqlite"
)

// ---------------------------------------------------------------- helpers

type playCtl struct {
	mu       sync.Mutex
	stopping chan struct{}
	samples  []PlaySample
	logs     []string
}

func newPlayCtl() *playCtl { return &playCtl{stopping: make(chan struct{})} }

func (c *playCtl) Stopping() <-chan struct{} { return c.stopping }
func (c *playCtl) SetTapeID(int64)           {}
func (c *playCtl) Sample(_ time.Time, s any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ps, ok := s.(PlaySample); ok {
		c.samples = append(c.samples, ps)
	}
}
func (c *playCtl) Logf(level, format string, args ...any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.logs = append(c.logs, level+": "+fmt.Sprintf(format, args...))
}

// fakeProducer acknowledges records asynchronously, like the real client.
type fakeProducer struct {
	mu     sync.Mutex
	recs   []*kgo.Record
	sentAt []time.Time
	failAt int // 1-based record number from which sends fail; 0 = never
	wg     sync.WaitGroup
}

func (f *fakeProducer) Produce(_ context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
	f.mu.Lock()
	f.recs = append(f.recs, r)
	f.sentAt = append(f.sentAt, time.Now())
	n := len(f.recs)
	f.mu.Unlock()
	var err error
	if f.failAt > 0 && n >= f.failAt {
		err = errors.New("NOT_ENOUGH_REPLICAS")
	}
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		promise(r, err)
	}()
}
func (f *fakeProducer) Flush(context.Context) error { f.wg.Wait(); return nil }
func (f *fakeProducer) Close()                      { f.wg.Wait() }

func (f *fakeProducer) records() []*kgo.Record {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*kgo.Record(nil), f.recs...)
}

func playStore(t *testing.T) store.Store {
	t.Helper()
	db, err := sqlite.Open(context.Background(), filepath.Join(t.TempDir(), "k.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// seedTape writes msgs (in the given seq order) into a new complete tape.
func seedTape(t *testing.T, s store.Store, name string, msgs []store.Message) store.Tape {
	t.Helper()
	ctx := context.Background()
	tp, err := s.Tapes().Create(ctx, store.Tape{Name: name})
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, m := range msgs {
		if int(m.Partition)+1 > counts[m.Topic] {
			counts[m.Topic] = int(m.Partition) + 1
		}
	}
	var topics []store.TapeTopic
	for tn, n := range counts {
		topics = append(topics, store.TapeTopic{Topic: tn, Partitions: n})
	}
	w, err := s.Tapes().NewWriter(ctx, tp.ID, topics)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append(ctx, msgs); err != nil {
		t.Fatal(err)
	}
	tp, err = w.Close(ctx, store.TapeComplete)
	if err != nil {
		t.Fatal(err)
	}
	return tp
}

func msg(topic string, part int32, off, ts int64, key string) store.Message {
	return store.Message{Topic: topic, Partition: part, Offset: off, TimestampMs: ts,
		Key: []byte(key), Value: []byte(fmt.Sprintf(`{"t":%q,"o":%d}`, topic, off))}
}

func targets(parts map[string]int) TargetLookup {
	return func(_ context.Context, _ store.Connection, topics []string) (map[string]int, error) {
		out := map[string]int{}
		for _, t := range topics {
			if n, ok := parts[t]; ok {
				out[t] = n
			} else {
				out[t] = -1
			}
		}
		return out, nil
	}
}

func label(r *kgo.Record) string { return fmt.Sprintf("%s/%d", r.Topic, r.Timestamp.UnixMilli()) }

var testConn = store.Connection{ID: 1, Name: "test-cluster", Environment: store.EnvTest}

// ---------------------------------------------------------------- tests

// memReader serves streams from memory, in slice order.
type memReader map[store.StreamKey][]store.Message

func (m memReader) StreamMessages(_ context.Context, _ []store.MixtapePart, k store.StreamKey, after int64, limit int) ([]store.Message, error) {
	var out []store.Message
	for _, msg := range m[k] {
		if msg.Seq > after && len(out) < limit {
			out = append(out, msg)
		}
	}
	return out, nil
}

func TestMergerOrder(t *testing.T) {
	// Partition a0's producer clock went backwards (ts 5 then 3): the merge
	// must keep partition order and still interleave other topics by time.
	a0 := store.StreamKey{TapeID: 1, Topic: "a", Partition: 0}
	b0 := store.StreamKey{TapeID: 1, Topic: "b", Partition: 0}
	b1 := store.StreamKey{TapeID: 1, Topic: "b", Partition: 1}
	e0 := store.StreamKey{TapeID: 2, Topic: "a", Partition: 0} // edits tape: same topic, other tape
	mk := func(k store.StreamKey, seq, ts int64) store.Message {
		return store.Message{TapeID: k.TapeID, Topic: k.Topic, Partition: k.Partition, Seq: seq, TimestampMs: ts}
	}
	r := memReader{
		a0: {mk(a0, 0, 1), mk(a0, 3, 5), mk(a0, 4, 3), mk(a0, 8, 9)},
		b0: {mk(b0, 1, 2), mk(b0, 5, 4), mk(b0, 6, 6)},
		b1: {mk(b1, 2, 2), mk(b1, 7, 6)},
		e0: {mk(e0, 0, 2)},
	}
	src := &Source{Streams: []store.Stream{{StreamKey: a0}, {StreamKey: b0}, {StreamKey: b1}, {StreamKey: e0}}}
	for _, page := range []int{1, 2, 100} {
		mg := NewMerger(r, src, page)
		var got []string
		for {
			m, ok, err := mg.Next(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				break
			}
			got = append(got, fmt.Sprintf("%s%d:%d", m.Topic, m.Partition, m.TimestampMs))
		}
		// ts 2 ties: topic a (tape 2) before topic b; b0 before b1.
		want := "a0:1 a0:2 b0:2 b1:2 b0:4 a0:5 a0:3 b0:6 b1:6 a0:9"
		if g := strings.Join(got, " "); g != want {
			t.Errorf("page %d:\n got %s\nwant %s", page, g, want)
		}
	}
}

func TestPlayParamsValidate(t *testing.T) {
	ok := PlayParams{Source: SourceRef{TapeID: 1}, ConnectionID: 1, TopicMap: map[string]string{" a ": " b ", "c": "c", "d": ""}}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	if ok.Speed != 1 || ok.Loops != 1 || ok.Partitioning != PartKeep || ok.Timestamps != TsOriginal || ok.Compression != "lz4" {
		t.Fatalf("defaults: %+v", ok)
	}
	if len(ok.TopicMap) != 1 || ok.Target("a") != "b" || ok.Target("c") != "c" || ok.Target("x") != "x" {
		t.Fatalf("topic map: %v", ok.TopicMap)
	}
	mx := PlayParams{Source: SourceRef{MixtapeID: 1}, ConnectionID: 1, Speed: 5, MaxSpeed: true, Loops: 3, LoopForever: true}
	if err := mx.Validate(); err != nil || mx.Speed != 0 || mx.Loops != 0 {
		t.Fatalf("max/forever: %v %+v", err, mx)
	}
	cases := []struct {
		field string
		mod   func(*PlayParams)
	}{
		{"source", func(p *PlayParams) { p.Source = SourceRef{} }},
		{"source", func(p *PlayParams) { p.Source = SourceRef{TapeID: 1, MixtapeID: 2} }},
		{"topic_map", func(p *PlayParams) { p.TopicMap = map[string]string{"a": "bad topic"} }},
		{"speed", func(p *PlayParams) { p.Speed = -1 }},
		{"speed", func(p *PlayParams) { p.Speed = 1e9 }},
		{"loops", func(p *PlayParams) { p.Loops = -2 }},
		{"loop_gap_ms", func(p *PlayParams) { p.LoopGapMs = -1 }},
		{"partitioning", func(p *PlayParams) { p.Partitioning = "random" }},
		{"timestamps", func(p *PlayParams) { p.Timestamps = "later" }},
		{"compression", func(p *PlayParams) { p.Compression = "brotli" }},
	}
	for _, c := range cases {
		p := PlayParams{Source: SourceRef{TapeID: 1}, ConnectionID: 1}
		c.mod(&p)
		var ve *store.ValidationError
		if err := p.Validate(); !errors.As(err, &ve) || ve.Field != c.field {
			t.Errorf("want %s error, got %v", c.field, err)
		}
	}
	prod := store.Connection{Name: "live", Environment: store.EnvProd}
	if err := CheckTarget(prod); err == nil || !strings.Contains(err.Error(), "record-only") {
		t.Errorf("prod target: %v", err)
	}
}

func TestPreflight(t *testing.T) {
	src := &Source{Topics: []SourceTopic{{Topic: "orders", Partitions: 3, Count: 10}, {Topic: "quotes", Partitions: 1, Count: 5}, {Topic: "trades", Partitions: 2}}}
	p := &PlayParams{Partitioning: PartKeep, TopicMap: map[string]string{"quotes": "orders", "trades": "missing"}}
	pf, err := RunPreflight(context.Background(), targets(map[string]int{"orders": 2}), testConn, src, p)
	if err != nil {
		t.Fatal(err)
	}
	if pf.OK || len(pf.Topics) != 3 {
		t.Fatalf("preflight: %+v", pf)
	}
	if !strings.Contains(pf.Topics[0].Problem, "has 2 partition(s)") || pf.Topics[1].Problem != "" ||
		!strings.Contains(pf.Topics[2].Problem, "does not exist") {
		t.Fatalf("problems: %+v", pf.Topics)
	}
	if len(pf.Warnings) != 1 || !strings.Contains(pf.Warnings[0], "merged into \"orders\"") {
		t.Fatalf("warnings: %v", pf.Warnings)
	}
	if pf.Err() == nil {
		t.Fatal("Err should report problems")
	}
	p.Partitioning = PartKey
	p.TopicMap = map[string]string{"trades": "orders"}
	pf, _ = RunPreflight(context.Background(), targets(map[string]int{"orders": 2, "quotes": 1}), testConn, src, p)
	if !pf.OK || pf.Err() != nil {
		t.Fatalf("key partitioning needs no partition match: %+v", pf)
	}
}

// threeTopics is a tape whose seq order (arrival, batched per partition)
// differs from timestamp order across topics.
func threeTopics() []store.Message {
	return []store.Message{
		msg("orders", 0, 0, 1000, "o1"), msg("orders", 0, 1, 1030, "o2"), msg("orders", 1, 0, 1010, "o3"),
		msg("quotes", 0, 0, 1005, "q1"), msg("quotes", 0, 1, 1020, "q2"),
		msg("trades", 0, 0, 1025, "t1"), msg("trades", 0, 1, 1040, "t2"),
	}
}

func TestPlayRunOrderMapAndLoops(t *testing.T) {
	s := playStore(t)
	tp := seedTape(t, s, "three", threeTopics())
	fp := &fakeProducer{}
	pl := &Player{Store: s, Targets: targets(map[string]int{"orders": 2, "q2": 1, "trades": 1}),
		NewProducer: func(store.Connection, ...kgo.Opt) (Producer, error) { return fp, nil }, PageSize: 1}
	ctl := newPlayCtl()
	start := time.Now()
	sum, err := pl.Run(context.Background(), testConn, PlayParams{
		Source: SourceRef{TapeID: tp.ID}, ConnectionID: 1, TopicMap: map[string]string{"quotes": "q2"},
		MaxSpeed: true, Loops: 2, LoopGapMs: 60, Timestamps: TsShift,
	}, ctl)
	if err != nil {
		t.Fatal(err)
	}
	recs := fp.records()
	if sum.StoppedBy != "end" || sum.Sent != 14 || sum.Acked != 14 || sum.LoopsCompleted != 2 || len(recs) != 14 {
		t.Fatalf("summary: %+v (records %d)", sum, len(recs))
	}
	// Timestamp order across topics, quotes renamed to q2.
	var order []string
	for _, r := range recs[:7] {
		order = append(order, r.Topic+":"+string(r.Key))
	}
	if got, want := strings.Join(order, " "), "orders:o1 q2:q1 orders:o3 q2:q2 trades:t1 orders:o2 trades:t2"; got != want {
		t.Fatalf("order:\n got %s\nwant %s", got, want)
	}
	// Shifted timestamps: first message stamped at the play start, recorded
	// gaps kept; loop 2 starts one span (40) + gap (60) later.
	t0 := recs[0].Timestamp.UnixMilli()
	if d := t0 - start.UnixMilli(); d < 0 || d > 1000 {
		t.Fatalf("first timestamp %d not at play start %d", t0, start.UnixMilli())
	}
	for i, r := range recs {
		want := t0 + recs[i%7].Timestamp.UnixMilli() - t0 + int64(i/7)*100
		if i < 7 {
			want = r.Timestamp.UnixMilli()
		}
		if r.Timestamp.UnixMilli() != want {
			t.Fatalf("record %d timestamp %d want %d", i, r.Timestamp.UnixMilli(), want)
		}
	}
	if recs[6].Timestamp.UnixMilli()-t0 != 40 || recs[7].Timestamp.UnixMilli()-t0 != 100 {
		t.Fatalf("gaps not kept: %d %d", recs[6].Timestamp.UnixMilli()-t0, recs[7].Timestamp.UnixMilli()-t0)
	}
	// Partitions kept; values untouched.
	if recs[2].Partition != 1 || string(recs[0].Value) != `{"t":"orders","o":0}` {
		t.Fatalf("record content: %+v", recs[2])
	}
	if sum.Topics["orders"] != 6 || sum.Topics["q2"] != 4 || sum.Topics["trades"] != 4 {
		t.Fatalf("per topic: %v", sum.Topics)
	}
	last := ctl.samples[len(ctl.samples)-1]
	if last.Acked != 14 || last.Loop != 2 || last.LoopSent != 7 || last.LoopTotal != 7 {
		t.Fatalf("final sample: %+v", last)
	}
}

func TestPlayRunTiming(t *testing.T) {
	s := playStore(t)
	tp := seedTape(t, s, "three", threeTopics()) // span 40 ms
	fp := &fakeProducer{}
	pl := &Player{Store: s, Targets: targets(map[string]int{"orders": 2, "quotes": 1, "trades": 1}),
		NewProducer: func(store.Connection, ...kgo.Opt) (Producer, error) { return fp, nil }}
	start := time.Now()
	// 0.2× speed: the 40 ms recording takes 200 ms; original timestamps.
	sum, err := pl.Run(context.Background(), testConn, PlayParams{Source: SourceRef{TapeID: tp.ID}, ConnectionID: 1, Speed: 0.2}, newPlayCtl())
	if err != nil {
		t.Fatal(err)
	}
	recs := fp.records()
	if sum.Acked != 7 || recs[0].Timestamp.UnixMilli() != 1000 || recs[6].Timestamp.UnixMilli() != 1040 {
		t.Fatalf("summary %+v", sum)
	}
	// Each send happens no earlier than its schedule, and not much later.
	for i, r := range recs {
		want := time.Duration(float64(r.Timestamp.UnixMilli()-1000)/0.2) * time.Millisecond
		got := fp.sentAt[i].Sub(start)
		if got < want-2*time.Millisecond || got > want+60*time.Millisecond {
			t.Errorf("record %d sent at %v, scheduled %v", i, got, want)
		}
	}
}

func TestPlayRunStopAndCancel(t *testing.T) {
	s := playStore(t)
	// Two messages one hour apart: the player waits in between.
	tp := seedTape(t, s, "gap", []store.Message{msg("a", 0, 0, 0, "1"), msg("a", 0, 1, 3_600_000, "2")})
	fp := &fakeProducer{}
	pl := &Player{Store: s, Targets: targets(map[string]int{"a": 1}),
		NewProducer: func(store.Connection, ...kgo.Opt) (Producer, error) { return fp, nil }, SampleEvery: 10 * time.Millisecond}

	ctl := newPlayCtl()
	time.AfterFunc(100*time.Millisecond, func() { close(ctl.stopping) })
	sum, err := pl.Run(context.Background(), testConn, PlayParams{Source: SourceRef{TapeID: tp.ID}, ConnectionID: 1}, ctl)
	if err != nil || sum.StoppedBy != "user" || sum.Acked != 1 {
		t.Fatalf("stop: %v %+v", err, sum)
	}
	ctl.mu.Lock()
	waiting := false
	for _, smp := range ctl.samples {
		waiting = waiting || smp.WaitMs > 3_000_000
	}
	ctl.mu.Unlock()
	if !waiting {
		t.Error("samples should report the wait for the next message")
	}

	ctx, cancel := context.WithCancelCause(context.Background())
	time.AfterFunc(50*time.Millisecond, func() { cancel(errors.New("cancelled by user")) })
	sum, err = pl.Run(ctx, testConn, PlayParams{Source: SourceRef{TapeID: tp.ID}, ConnectionID: 1, LoopForever: true}, newPlayCtl())
	if err == nil || sum.StoppedBy != "cancelled" {
		t.Fatalf("cancel: %v %+v", err, sum)
	}
}

func TestPlayRunProduceError(t *testing.T) {
	s := playStore(t)
	var msgs []store.Message
	for i := int64(0); i < 500; i++ {
		msgs = append(msgs, msg("a", 0, i, 1000+i, fmt.Sprint(i)))
	}
	tp := seedTape(t, s, "many", msgs)
	fp := &fakeProducer{failAt: 50}
	pl := &Player{Store: s, Targets: targets(map[string]int{"a": 1}),
		NewProducer: func(store.Connection, ...kgo.Opt) (Producer, error) { return fp, nil }}
	sum, err := pl.Run(context.Background(), testConn, PlayParams{Source: SourceRef{TapeID: tp.ID}, ConnectionID: 1, MaxSpeed: true, LoopForever: true}, newPlayCtl())
	if err == nil || !strings.Contains(err.Error(), "NOT_ENOUGH_REPLICAS") || sum.StoppedBy != "error" {
		t.Fatalf("want produce error, got %v %+v", err, sum)
	}
	if sum.Errors == 0 || sum.Acked != 49 || sum.FirstError == "" {
		t.Fatalf("counters: %+v", sum)
	}
}

func TestPlayPreflightBlocksAndDryRun(t *testing.T) {
	s := playStore(t)
	tp := seedTape(t, s, "three", threeTopics())
	fp := &fakeProducer{}
	pl := &Player{Store: s, Targets: targets(map[string]int{"orders": 1, "quotes": 1}),
		NewProducer: func(store.Connection, ...kgo.Opt) (Producer, error) { return fp, nil }}
	_, err := pl.Run(context.Background(), testConn, PlayParams{Source: SourceRef{TapeID: tp.ID}, ConnectionID: 1}, newPlayCtl())
	if err == nil || !strings.Contains(err.Error(), `"trades" does not exist`) || !strings.Contains(err.Error(), "has 1 partition(s)") {
		t.Fatalf("preflight should block: %v", err)
	}
	if len(fp.records()) != 0 {
		t.Fatal("nothing may be sent when the preflight fails")
	}

	pl.Targets = targets(map[string]int{"orders": 4, "quotes": 1, "trades": 1})
	dr, err := pl.DryRun(context.Background(), testConn, PlayParams{
		Source: SourceRef{TapeID: tp.ID}, ConnectionID: 1, Speed: 2, Loops: 2, Partitioning: PartKey,
	}, 9)
	if err != nil {
		t.Fatal(err)
	}
	if len(dr.Messages) != 9 || dr.Source.Count != 7 || !dr.Preflight.OK || dr.LoopDurationMs != 20 {
		t.Fatalf("dry run: %d messages, %+v", len(dr.Messages), dr)
	}
	first, eighth := dr.Messages[0], dr.Messages[7]
	if first.SendOffsetMs != 0 || dr.Messages[6].SendOffsetMs != 20 || eighth.Loop != 2 || eighth.SendOffsetMs != 20 {
		t.Fatalf("send offsets: %v %v %+v", first.SendOffsetMs, dr.Messages[6].SendOffsetMs, eighth)
	}
	// Keyed: partition computed with murmur2, stable across runs.
	if first.Partition == nil || *first.Partition < 0 || *first.Partition > 3 {
		t.Fatalf("partition: %v", first.Partition)
	}
	again, _ := pl.DryRun(context.Background(), testConn, PlayParams{Source: SourceRef{TapeID: tp.ID}, ConnectionID: 1, Partitioning: PartKey}, 1)
	if *again.Messages[0].Partition != *first.Partition {
		t.Fatal("key partition not deterministic")
	}
	if len(fp.records()) != 0 {
		t.Fatal("a dry run must not produce")
	}
}

func TestPlayMixtapeSource(t *testing.T) {
	s := playStore(t)
	ctx := context.Background()
	orig := seedTape(t, s, "orig", threeTopics())
	edits := seedTape(t, s, "orig (edits)", []store.Message{msg("orders", 0, 1, 1030, "o2-edited")})
	mx, err := s.Mixtapes().Create(ctx, store.Mixtape{Name: "mix", Parts: []store.MixtapePart{
		{TapeID: orig.ID, Filter: store.MessageFilter{Topics: []string{"orders"}}},
		{TapeID: orig.ID, Filter: store.MessageFilter{Key: "o2"}}, // overlaps the first part
		{TapeID: edits.ID},
	}})
	if err != nil {
		t.Fatal(err)
	}
	src, err := LoadSource(ctx, s, SourceRef{MixtapeID: mx.ID})
	if err != nil {
		t.Fatal(err)
	}
	if src.Count != 4 || src.Name != "mix" || len(src.Topics) != 1 || src.Topics[0].Partitions != 2 {
		t.Fatalf("source: %+v", src)
	}
	var keys []string
	mg := NewMerger(s.Mixtapes(), &src, 0)
	for {
		m, ok, err := mg.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		keys = append(keys, string(m.Key))
	}
	// Same timestamp (1030): the original tape sorts before its edits tape.
	if got := strings.Join(keys, " "); got != "o1 o3 o2 o2-edited" {
		t.Fatalf("mixtape order: %s", got)
	}

	if _, err := LoadSource(ctx, s, SourceRef{TapeID: 999}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing tape: %v", err)
	}
	rec, _ := s.Tapes().Create(ctx, store.Tape{Name: "busy"})
	if _, err := LoadSource(ctx, s, SourceRef{TapeID: rec.ID}); err == nil || !strings.Contains(err.Error(), "still recording") {
		t.Fatalf("recording tape: %v", err)
	}
}
