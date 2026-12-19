//go:build integration

package engine

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"kassette/internal/store"
	"kassette/internal/store/sqlite"
	"kassette/internal/testkafka"
)

type fakeCtl struct {
	mu       sync.Mutex
	stopping chan struct{}
	samples  []RecordSample
	tapeID   int64
}

func newCtl() *fakeCtl { return &fakeCtl{stopping: make(chan struct{})} }

func (c *fakeCtl) Stopping() <-chan struct{} { return c.stopping }
func (c *fakeCtl) Sample(_ time.Time, s any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.samples = append(c.samples, s.(RecordSample))
}
func (c *fakeCtl) Logf(string, string, ...any) {}
func (c *fakeCtl) SetTapeID(id int64)          { c.tapeID = id }
func (c *fakeCtl) records() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.samples) == 0 {
		return 0
	}
	return c.samples[len(c.samples)-1].Records
}

// newStore opens a fresh store and saves conn in it (tapes reference it).
func newStore(t *testing.T, conn *store.Connection) store.Store {
	db, err := sqlite.Open(context.Background(), filepath.Join(t.TempDir(), "k.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	c, err := db.Connections().Create(context.Background(), *conn)
	if err != nil {
		t.Fatal(err)
	}
	*conn = c
	return db
}

func allMessages(t *testing.T, s store.Store, tapeID int64) []store.Message {
	var out []store.Message
	after := int64(-1)
	for {
		page, err := s.Tapes().Messages(context.Background(), tapeID, store.MessageQuery{AfterSeq: after, Limit: 5000})
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			return out
		}
		out = append(out, page...)
		after = page[len(page)-1].Seq
	}
}

func TestRecordIntegration(t *testing.T) {
	addr := testkafka.Start(t)
	conn := store.Connection{Name: "it", Environment: store.EnvTest, BootstrapServers: []string{addr}, Security: store.SecPlaintext}
	base := time.Now().Add(-time.Hour).Truncate(time.Second)

	t.Run("AtEndThreeTopics", func(t *testing.T) {
		parts := map[string]int32{"it.a": 3, "it.b": 2, "it.c": 1}
		type key struct {
			topic string
			p     int32
			off   int64
		}
		want := map[key]*kgo.Record{}
		var recs []*kgo.Record
		for topic, n := range parts {
			testkafka.CreateTopic(t, addr, topic, n)
			for i := 0; i < 200; i++ {
				r := &kgo.Record{Topic: topic, Partition: int32(i) % n, Timestamp: base.Add(time.Duration(i) * time.Millisecond),
					Value: []byte(fmt.Sprintf(`{"topic":%q,"i":%d}`, topic, i))}
				if i%10 != 0 {
					r.Key = []byte(fmt.Sprintf("k%d", i))
				}
				if i%7 == 0 {
					r.Headers = []kgo.RecordHeader{{Key: "trace", Value: []byte{0, 1, byte(i)}}}
				}
				recs = append(recs, r)
			}
		}
		testkafka.Produce(t, addr, recs...)
		for _, r := range recs {
			want[key{r.Topic, r.Partition, r.Offset}] = r
		}

		s := newStore(t, &conn)
		ctl := newCtl()
		rec := &Recorder{Store: s}
		sum, err := rec.Run(context.Background(), conn, RecordParams{Name: "three", Topics: []string{"it.a", "it.b", "it.c"},
			Start: StartEarliest, Stop: RecordStop{AtEnd: true}}, ctl)
		if err != nil {
			t.Fatal(err)
		}
		if sum.Records != 600 || sum.StoppedBy != "end" || sum.Partitions != 6 || ctl.tapeID != sum.TapeID {
			t.Fatalf("summary: %+v", sum)
		}
		tape, _ := s.Tapes().Get(context.Background(), sum.TapeID)
		if tape.Status != store.TapeComplete || len(tape.Topics) != 3 || tape.SourceConnName != "it" {
			t.Fatalf("tape: %+v", tape)
		}
		for _, tt := range tape.Topics {
			if int32(tt.Partitions) != parts[tt.Topic] || tt.RecordCount != 200 {
				t.Fatalf("topic stats: %+v", tt)
			}
		}

		msgs := allMessages(t, s, sum.TapeID)
		if len(msgs) != 600 {
			t.Fatalf("stored %d", len(msgs))
		}
		lastOff := map[string]int64{}
		for _, m := range msgs {
			pk := fmt.Sprintf("%s/%d", m.Topic, m.Partition)
			if prev, ok := lastOff[pk]; ok && m.Offset <= prev {
				t.Fatalf("partition order broken at %s: %d after %d", pk, m.Offset, prev)
			}
			lastOff[pk] = m.Offset
			w := want[key{m.Topic, m.Partition, m.Offset}]
			if w == nil {
				t.Fatalf("unexpected message %s@%d", pk, m.Offset)
			}
			if !bytes.Equal(m.Value, w.Value) || !bytes.Equal(m.Key, w.Key) || (m.Key == nil) != (w.Key == nil) {
				t.Fatalf("content mismatch at %s@%d: key %q/%q", pk, m.Offset, m.Key, w.Key)
			}
			if m.TimestampMs != w.Timestamp.UnixMilli() || len(m.Headers) != len(w.Headers) {
				t.Fatalf("ts/headers mismatch at %s@%d", pk, m.Offset)
			}
			if len(w.Headers) > 0 && !bytes.Equal(m.Headers[0].Value, w.Headers[0].Value) {
				t.Fatalf("header value mismatch")
			}
		}

		// Recording must not create consumer groups or commit offsets.
		cl, _ := kgo.NewClient(kgo.SeedBrokers(addr))
		defer cl.Close()
		groups, err := kadm.NewClient(cl).ListGroups(context.Background())
		if err != nil || len(groups) != 0 {
			t.Fatalf("groups created: %v %v", groups.Groups(), err)
		}
	})

	t.Run("TimeWindowAndRegex", func(t *testing.T) {
		testkafka.CreateTopic(t, addr, "win.x", 2)
		testkafka.CreateTopic(t, addr, "other", 1)
		var recs []*kgo.Record
		for i := 0; i < 100; i++ {
			recs = append(recs, &kgo.Record{Topic: "win.x", Partition: int32(i % 2), Timestamp: base.Add(time.Duration(i) * time.Second), Value: []byte{byte(i)}})
		}
		recs = append(recs, &kgo.Record{Topic: "other", Value: []byte("ignored")})
		testkafka.Produce(t, addr, recs...)

		s := newStore(t, &conn)
		sum, err := (&Recorder{Store: s}).Run(context.Background(), conn, RecordParams{Name: "win", TopicRegex: `^win\.`,
			Start: StartTimestamp, FromMs: base.Add(20 * time.Second).UnixMilli(),
			Stop: RecordStop{ToMs: base.Add(50 * time.Second).UnixMilli()}}, newCtl())
		if err != nil {
			t.Fatal(err)
		}
		if sum.Records != 30 || len(sum.Topics) != 1 {
			t.Fatalf("want 30 records from win.x only, got %+v", sum)
		}
		for _, m := range allMessages(t, s, sum.TapeID) {
			if m.Value[0] < 20 || m.Value[0] >= 50 {
				t.Fatalf("out-of-window record %d", m.Value[0])
			}
		}
	})

	t.Run("LatestMaxMessagesWhileProducing", func(t *testing.T) {
		testkafka.CreateTopic(t, addr, "live", 3)
		s := newStore(t, &conn)
		ctl := newCtl()
		done := make(chan RecordSummary)
		go func() {
			sum, err := (&Recorder{Store: s}).Run(context.Background(), conn, RecordParams{Name: "live", Topics: []string{"live"},
				Start: StartLatest, Stop: RecordStop{MaxMessages: 50}}, ctl)
			if err != nil {
				t.Error(err)
			}
			done <- sum
		}()
		time.Sleep(2 * time.Second) // let the recorder take its start offsets
		var recs []*kgo.Record
		for i := 0; i < 100; i++ {
			recs = append(recs, &kgo.Record{Topic: "live", Partition: int32(i % 3), Value: []byte("v")})
		}
		testkafka.Produce(t, addr, recs...)
		select {
		case sum := <-done:
			if sum.Records != 50 || sum.StoppedBy != "max_messages" {
				t.Fatalf("summary: %+v", sum)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("recording did not stop")
		}
	})

	t.Run("ManualStopAndCancel", func(t *testing.T) {
		testkafka.CreateTopic(t, addr, "manual", 1)
		s := newStore(t, &conn)
		for _, mode := range []string{"stop", "cancel"} {
			ctl := newCtl()
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan RecordSummary)
			go func() {
				sum, _ := (&Recorder{Store: s}).Run(ctx, conn, RecordParams{Name: mode, Topics: []string{"manual"}, Start: StartLatest}, ctl)
				done <- sum
			}()
			time.Sleep(2 * time.Second)
			var recs []*kgo.Record
			for i := 0; i < 10; i++ {
				recs = append(recs, &kgo.Record{Topic: "manual", Value: []byte("m")})
			}
			testkafka.Produce(t, addr, recs...)
			deadline := time.Now().Add(15 * time.Second)
			for ctl.records() < 10 && time.Now().Before(deadline) {
				time.Sleep(100 * time.Millisecond)
			}
			if mode == "stop" {
				close(ctl.stopping)
			} else {
				cancel()
			}
			sum := <-done
			cancel()
			tape, _ := s.Tapes().Get(context.Background(), sum.TapeID)
			wantStatus, wantBy := store.TapeComplete, "user"
			if mode == "cancel" {
				wantStatus, wantBy = store.TapeIncomplete, "cancelled"
			}
			if sum.Records != 10 || sum.StoppedBy != wantBy || tape.Status != wantStatus || tape.RecordCount != 10 {
				t.Fatalf("%s: summary %+v, tape %s/%d", mode, sum, tape.Status, tape.RecordCount)
			}
		}
	})

	t.Run("MissingTopic", func(t *testing.T) {
		_, err := (&Recorder{Store: newStore(t, &conn)}).Run(context.Background(), conn,
			RecordParams{Name: "x", Topics: []string{"does.not.exist"}, Start: StartEarliest}, newCtl())
		if err == nil {
			t.Fatal("expected error")
		}
	})
}
