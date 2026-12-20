//go:build integration

package engine

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"kassette/internal/store"
	"kassette/internal/testkafka"
)

// consumeAll reads n records from the start of topics (no consumer group).
func consumeAll(t *testing.T, addr string, n int, topics ...string) []*kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.ConsumeTopics(topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var out []*kgo.Record
	for len(out) < n {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("consumed %d of %d records from %v", len(out), n, topics)
		}
		fs.EachRecord(func(r *kgo.Record) { out = append(out, r) })
	}
	return out
}

func TestPlayIntegration(t *testing.T) {
	addr := testkafka.Start(t)
	conn := store.Connection{Name: "it", Environment: store.EnvTest, BootstrapServers: []string{addr}, Security: store.SecPlaintext}
	s := newStore(t, &conn)
	base := time.Now().Add(-time.Hour).Truncate(time.Second)

	// Three topics produced one after another, but with interleaved
	// timestamps: the recording's arrival order differs from time order.
	src := []string{"pl.a", "pl.b", "pl.c"}
	var recs []*kgo.Record
	for ti, topic := range src {
		testkafka.CreateTopic(t, addr, topic, 2)
		for i := 0; i < 100; i++ {
			r := &kgo.Record{Topic: topic, Partition: int32(i % 2),
				Timestamp: base.Add(time.Duration(i*3+ti) * time.Millisecond),
				Key:       []byte(fmt.Sprintf("%s-%d", topic, i)), Value: []byte(fmt.Sprintf(`{"t":%d,"i":%d}`, ti, i))}
			if i%10 == 0 {
				r.Key = nil
			}
			if i%25 == 0 {
				r.Value = nil // tombstone
			}
			if i%7 == 0 {
				r.Headers = []kgo.RecordHeader{{Key: "trace", Value: []byte{0, byte(i)}}, {Key: "empty"}}
			}
			recs = append(recs, r)
		}
	}
	testkafka.Produce(t, addr, recs...)

	rsum, err := (&Recorder{Store: s}).Run(context.Background(), conn,
		RecordParams{Name: "it-src", Topics: src, Start: StartEarliest, Stop: RecordStop{AtEnd: true}}, newCtl())
	if err != nil || rsum.Records != 300 {
		t.Fatalf("record: %v %+v", err, rsum)
	}

	t.Run("SameShapeKeepsContentAndPartitionOrder", func(t *testing.T) {
		tmap := map[string]string{}
		var targets []string
		for _, topic := range src {
			tmap[topic] = topic + ".out"
			targets = append(targets, topic+".out")
			testkafka.CreateTopic(t, addr, topic+".out", 2)
		}
		ctl := newPlayCtl()
		sum, err := (&Player{Store: s}).Run(context.Background(), conn, PlayParams{
			Source: SourceRef{TapeID: rsum.TapeID}, ConnectionID: conn.ID, TopicMap: tmap, MaxSpeed: true,
		}, ctl)
		if err != nil || sum.Acked != 300 || sum.Errors != 0 || sum.StoppedBy != "end" {
			t.Fatalf("play: %v %+v", err, sum)
		}
		got := consumeAll(t, addr, 300, targets...)
		// Group by partition and compare with the source, in offset order.
		type pk struct {
			topic string
			p     int32
		}
		want := map[pk][]*kgo.Record{}
		for _, r := range recs {
			k := pk{r.Topic + ".out", r.Partition}
			want[k] = append(want[k], r)
		}
		have := map[pk][]*kgo.Record{}
		for _, r := range got {
			k := pk{r.Topic, r.Partition}
			have[k] = append(have[k], r)
		}
		for k, ws := range want {
			hs := have[k]
			sort.Slice(hs, func(i, j int) bool { return hs[i].Offset < hs[j].Offset })
			if len(hs) != len(ws) {
				t.Fatalf("%v: %d records, want %d", k, len(hs), len(ws))
			}
			for i, w := range ws {
				h := hs[i]
				if !bytes.Equal(h.Key, w.Key) || (h.Key == nil) != (w.Key == nil) ||
					!bytes.Equal(h.Value, w.Value) || (h.Value == nil) != (w.Value == nil) {
					t.Fatalf("%v #%d: key %q value %q, want %q %q", k, i, h.Key, h.Value, w.Key, w.Value)
				}
				if !h.Timestamp.Equal(w.Timestamp) {
					t.Fatalf("%v #%d: timestamp %v, want %v", k, i, h.Timestamp, w.Timestamp)
				}
				if len(h.Headers) != len(w.Headers) {
					t.Fatalf("%v #%d: %d headers, want %d", k, i, len(h.Headers), len(w.Headers))
				}
				for j := range w.Headers {
					if h.Headers[j].Key != w.Headers[j].Key || !bytes.Equal(h.Headers[j].Value, w.Headers[j].Value) {
						t.Fatalf("%v #%d: header %d differs", k, i, j)
					}
				}
			}
		}
	})

	t.Run("MergedIntoOneTopicFollowsTimestampOrder", func(t *testing.T) {
		// A single partition records the exact send order in its offsets.
		testkafka.CreateTopic(t, addr, "pl.merged", 1)
		tmap := map[string]string{"pl.a": "pl.merged", "pl.b": "pl.merged", "pl.c": "pl.merged"}
		sum, err := (&Player{Store: s}).Run(context.Background(), conn, PlayParams{
			Source: SourceRef{TapeID: rsum.TapeID}, ConnectionID: conn.ID, TopicMap: tmap,
			Speed: 20, Loops: 2, LoopGapMs: 1, Partitioning: PartKey, Timestamps: TsShift,
		}, newPlayCtl())
		if err != nil || sum.Acked != 600 || sum.LoopsCompleted != 2 {
			t.Fatalf("play: %v %+v", err, sum)
		}
		got := consumeAll(t, addr, 600, "pl.merged")
		sort.Slice(got, func(i, j int) bool { return got[i].Offset < got[j].Offset })
		// Loop 1 then loop 2, each strictly in recorded time order; shifted
		// timestamps keep the 1 ms gaps and continue across the loop.
		for i := 1; i < len(got); i++ {
			if d := got[i].Timestamp.Sub(got[i-1].Timestamp); d != time.Millisecond {
				t.Fatalf("record %d: timestamp step %v, want 1ms (send order broken?)", i, d)
			}
		}
		// Recorded offsets 3 and 4 are pl.a #1 and pl.b #1, in both loops.
		for _, c := range []struct {
			i    int
			want string
		}{{3, `{"t":0,"i":1}`}, {4, `{"t":1,"i":1}`}, {303, `{"t":0,"i":1}`}, {599, `{"t":2,"i":99}`}} {
			if string(got[c.i].Value) != c.want {
				t.Fatalf("record %d: %q, want %s", c.i, got[c.i].Value, c.want)
			}
		}
		// 20× speed: 600 ms of recorded time (2 loops of 299 ms + 1 ms gap
		// between) takes about 30 ms; it must not have run at the original pace.
		if sum.DurationMs > 5000 {
			t.Fatalf("took %d ms", sum.DurationMs)
		}
	})
}
