package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"kassette/internal/engine"
	"kassette/internal/store"
)

type memProducer struct {
	mu   sync.Mutex
	recs []*kgo.Record
}

func (p *memProducer) Produce(_ context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
	p.mu.Lock()
	p.recs = append(p.recs, r)
	p.mu.Unlock()
	promise(r, nil)
}
func (p *memProducer) Flush(context.Context) error { return nil }
func (p *memProducer) Close()                      {}

// playHarness has a "test" connection, a 10-message tape on topic "orders"
// (2 partitions) and a fake target cluster.
func playHarness(t *testing.T, topics map[string]int) (*harness, *memProducer, store.Connection, store.Tape) {
	h := newHarness(t)
	conn, err := h.db.Connections().Create(context.Background(), store.Connection{
		Name: "target", Environment: store.EnvTest, Security: store.SecPlaintext, BootstrapServers: []string{"k:9092"},
	})
	if err != nil {
		t.Fatal(err)
	}
	prod := &memProducer{}
	h.srv.opts.Player = &engine.Player{
		Targets: func(_ context.Context, _ store.Connection, names []string) (map[string]int, error) {
			if topics == nil {
				return nil, errors.New("cannot reach brokers: dial tcp k:9092: connection refused")
			}
			out := map[string]int{}
			for _, n := range names {
				if p, ok := topics[n]; ok {
					out[n] = p
				} else {
					out[n] = -1
				}
			}
			return out, nil
		},
		NewProducer: func(store.Connection, ...kgo.Opt) (engine.Producer, error) { return prod, nil },
	}
	return h, prod, conn, seedTape(t, h.db, "orders-tape", 10)
}

func TestPlaySourceAndDryRun(t *testing.T) {
	h, prod, conn, tp := playHarness(t, map[string]int{"orders": 2})

	rec, body := h.do("GET", "/api/v1/jobs/play/source?tape_id="+itoa(int(tp.ID)), nil)
	if rec.Code != 200 || body["count"] != 10.0 || body["kind"] != "tape" {
		t.Fatalf("source: %d %s", rec.Code, rec.Body)
	}
	topics := body["topics"].([]any)
	if len(topics) != 1 || topics[0].(map[string]any)["partitions"] != 2.0 {
		t.Fatalf("source topics: %v", topics)
	}
	if rec, _ = h.do("GET", "/api/v1/jobs/play/source", nil); rec.Code != 400 {
		t.Fatalf("no source: %d", rec.Code)
	}

	req := map[string]any{"source": map[string]any{"tape_id": tp.ID}, "connection_id": conn.ID, "n": 3, "timestamps": "shift"}
	rec, body = h.do("POST", "/api/v1/jobs/play/dry-run", req)
	if rec.Code != 200 {
		t.Fatalf("dry run: %d %s", rec.Code, rec.Body)
	}
	var dr engine.DryRun
	if err := json.Unmarshal(rec.Body.Bytes(), &dr); err != nil {
		t.Fatal(err)
	}
	if len(dr.Messages) != 3 || !dr.Preflight.OK || dr.Messages[1].SendOffsetMs != 1 || *dr.Messages[1].Partition != 1 {
		t.Fatalf("dry run body: %s", rec.Body)
	}
	if string(dr.Messages[0].Value) != `{"id":0,"status":"new"}` || dr.Messages[0].Headers[0].Key != "trace" {
		t.Fatalf("dry run payload: %+v", dr.Messages[0])
	}

	// A missing target topic is reported in the preflight, not as an error.
	req["topic_map"] = map[string]string{"orders": "elsewhere"}
	rec, body = h.do("POST", "/api/v1/jobs/play/dry-run", req)
	pf := body["preflight"].(map[string]any)
	if rec.Code != 200 || pf["ok"] != false || !strings.Contains(rec.Body.String(), `\"elsewhere\" does not exist`) {
		t.Fatalf("dry run preflight: %d %s", rec.Code, rec.Body)
	}
	if len(prod.recs) != 0 {
		t.Fatal("a dry run must not produce")
	}
}

func TestStartPlay(t *testing.T) {
	h, prod, conn, tp := playHarness(t, map[string]int{"orders": 1, "copy": 4})
	base := func() map[string]any {
		return map[string]any{"source": map[string]any{"tape_id": tp.ID}, "connection_id": conn.ID, "max_speed": true}
	}

	// Keeping partitions needs 2 partitions; "orders" has 1.
	rec, body := h.do("POST", "/api/v1/jobs/play", base())
	e := body["error"].(map[string]any)
	if rec.Code != 400 || e["code"] != "preflight" || !strings.Contains(e["message"].(string), "add partitions or hash by key") {
		t.Fatalf("preflight: %d %s", rec.Code, rec.Body)
	}

	p := base()
	p["topic_map"] = map[string]string{"orders": "copy"}
	p["loops"] = 3
	rec, body = h.do("POST", "/api/v1/jobs/play", p)
	if rec.Code != http.StatusAccepted || body["type"] != "play" || body["tape_id"] != float64(tp.ID) {
		t.Fatalf("start: %d %s", rec.Code, rec.Body)
	}
	id := int64(body["id"].(float64))
	waitJob(t, h, id, store.JobSucceeded)
	j, _ := h.db.Jobs().Get(context.Background(), id)
	var sum engine.PlaySummary
	if err := json.Unmarshal(j.Summary, &sum); err != nil {
		t.Fatal(err)
	}
	if sum.Acked != 30 || sum.LoopsCompleted != 3 || sum.Topics["copy"] != 30 || sum.StoppedBy != "end" {
		t.Fatalf("summary: %+v", sum)
	}
	prod.mu.Lock()
	if len(prod.recs) != 30 || prod.recs[0].Topic != "copy" || prod.recs[3].Value != nil {
		t.Fatalf("records: %d %+v", len(prod.recs), prod.recs[0])
	}
	prod.mu.Unlock()

	// Validation, prod guard and an unknown connection.
	bad := base()
	bad["speed"] = -3
	bad["max_speed"] = false
	if rec, body = h.do("POST", "/api/v1/jobs/play", bad); rec.Code != 400 || body["error"].(map[string]any)["details"].(map[string]any)["field"] != "speed" {
		t.Fatalf("speed: %d %s", rec.Code, rec.Body)
	}
	live, _ := h.db.Connections().Create(context.Background(), store.Connection{
		Name: "live", Environment: store.EnvProd, Security: store.SecPlaintext, BootstrapServers: []string{"p:9092"},
	})
	pr := base()
	pr["connection_id"] = live.ID
	if rec, _ = h.do("POST", "/api/v1/jobs/play", pr); rec.Code != 400 || !strings.Contains(rec.Body.String(), "record-only") {
		t.Fatalf("prod: %d %s", rec.Code, rec.Body)
	}
	pr["connection_id"] = 999
	if rec, _ = h.do("POST", "/api/v1/jobs/play", pr); rec.Code != 404 {
		t.Fatalf("unknown connection: %d", rec.Code)
	}
}

func TestPlayKafkaUnreachable(t *testing.T) {
	h, _, conn, tp := playHarness(t, nil)
	rec, body := h.do("POST", "/api/v1/jobs/play/dry-run", map[string]any{"source": map[string]any{"tape_id": tp.ID}, "connection_id": conn.ID})
	if rec.Code != http.StatusBadGateway || body["error"].(map[string]any)["code"] != "kafka" {
		t.Fatalf("unreachable: %d %s", rec.Code, rec.Body)
	}
}
