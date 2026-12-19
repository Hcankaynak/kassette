package api

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"kassette/internal/jobs"
	"kassette/internal/store"
)

func (h *harness) startFake(fn jobs.Func) store.Job {
	h.t.Helper()
	j, err := h.srv.opts.Runner.Start(jobs.Spec{Type: store.JobRecord, CreatedBy: "t"}, fn)
	if err != nil {
		h.t.Fatal(err)
	}
	return j
}

func untilStopped(ctx context.Context, c *jobs.Control) (any, error) {
	c.Sample(time.Now(), map[string]int{"records": 7})
	select {
	case <-c.Stopping():
		return map[string]string{"stopped_by": "user"}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func waitJob(t *testing.T, h *harness, id int64, want store.JobStatus) {
	t.Helper()
	for i := 0; i < 200; i++ {
		j, _ := h.srv.opts.Store.Jobs().Get(context.Background(), id)
		if j.Status == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("job %d never reached %s", id, want)
}

func TestRecordValidation(t *testing.T) {
	h := newHarness(t)
	rec, body := h.do("POST", "/api/v1/jobs/record", map[string]any{"name": "x", "topics": []string{"a"}, "start": "earliest"})
	if rec.Code != 400 || !strings.Contains(rec.Body.String(), "connection_id") {
		t.Fatalf("missing connection: %d %s", rec.Code, rec.Body)
	}
	rec, _ = h.do("POST", "/api/v1/jobs/record", map[string]any{"connection_id": 99, "name": "x", "topics": []string{"a"}, "start": "earliest"})
	if rec.Code != 404 {
		t.Fatalf("unknown connection: %d", rec.Code)
	}
	rec, body = h.do("POST", "/api/v1/jobs/record", map[string]any{"connection_id": 1, "name": "x", "start": "earliest"})
	if rec.Code != 400 || body["error"].(map[string]any)["details"].(map[string]any)["field"] != "topics" {
		t.Fatalf("no topics: %d %s", rec.Code, rec.Body)
	}
	rec, _ = h.do("POST", "/api/v1/jobs/record", map[string]any{"connection_id": 1, "name": "x", "topics": []string{"a"}, "start": "latest", "stop": map[string]any{"at_end": true}})
	if rec.Code != 400 {
		t.Fatalf("latest+at_end: %d", rec.Code)
	}
}

func TestJobLifecycleEndpoints(t *testing.T) {
	h := newHarness(t)
	j := h.startFake(untilStopped)

	rec, body := h.do("GET", "/api/v1/jobs", nil)
	if rec.Code != 200 || len(body["items"].([]any)) != 1 {
		t.Fatalf("list: %s", rec.Body)
	}
	p := "/api/v1/jobs/" + itoa(int(j.ID))
	if rec, body = h.do("GET", p, nil); rec.Code != 200 || body["status"] != "running" {
		t.Fatalf("get: %s", rec.Body)
	}
	if rec, _ = h.do("POST", p+"/stop", nil); rec.Code != 202 {
		t.Fatalf("stop: %d", rec.Code)
	}
	waitJob(t, h, j.ID, store.JobSucceeded)
	if rec, _ = h.do("POST", p+"/stop", nil); rec.Code != 409 {
		t.Fatalf("stop finished job: %d", rec.Code)
	}
	if rec, body = h.do("GET", p+"/metrics", nil); rec.Code != 200 || len(body["items"].([]any)) != 1 {
		t.Fatalf("metrics: %s", rec.Body)
	}
	rec, _ = h.do("GET", p+"/report.json", nil)
	if rec.Code != 200 || !strings.Contains(rec.Header().Get("Content-Disposition"), "attachment") || !strings.Contains(rec.Body.String(), `"stopped_by":"user"`) {
		t.Fatalf("report: %d %s", rec.Code, rec.Body)
	}

	a, b := h.startFake(untilStopped), h.startFake(untilStopped)
	if rec, body = h.do("POST", "/api/v1/jobs/stop-all", nil); rec.Code != 200 || body["cancelled"].(float64) != 2 {
		t.Fatalf("stop-all: %s", rec.Body)
	}
	waitJob(t, h, a.ID, store.JobCancelled)
	waitJob(t, h, b.ID, store.JobCancelled)

	c := h.startFake(untilStopped)
	h.do("POST", "/api/v1/jobs/"+itoa(int(c.ID))+"/cancel", nil)
	waitJob(t, h, c.ID, store.JobCancelled)
}

func TestJobEventsSSE(t *testing.T) {
	h := newHarness(t)
	ts := httptest.NewServer(h.srv)
	defer ts.Close()
	j := h.startFake(untilStopped)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/api/v1/jobs/"+itoa(int(j.ID))+"/events", nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if ct := res.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content-type %q", ct)
	}
	sc := bufio.NewScanner(res.Body)
	var events []string
	stopped := false
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "event: ") {
			ev := strings.TrimPrefix(line, "event: ")
			events = append(events, ev)
			if ev == "job" && !stopped {
				stopped = true
				h.srv.opts.Runner.Stop(j.ID)
			}
		}
		if strings.HasPrefix(line, "data: ") && strings.Contains(line, `"succeeded"`) {
			break
		}
	}
	if len(events) < 3 || events[0] != "job" {
		t.Fatalf("events: %v", events)
	}
}

func TestTapesEndpoints(t *testing.T) {
	h := newHarness(t)
	tp, _ := h.srv.opts.Store.Tapes().Create(context.Background(), store.Tape{Name: "cap", Tags: []string{"x"}})
	rec, body := h.do("GET", "/api/v1/tapes?q=ca", nil)
	if rec.Code != 200 || len(body["items"].([]any)) != 1 {
		t.Fatalf("list: %s", rec.Body)
	}
	if rec, body = h.do("GET", "/api/v1/tapes/"+itoa(int(tp.ID)), nil); rec.Code != 200 || body["status"] != "recording" {
		t.Fatalf("get: %s", rec.Body)
	}
	if rec, _ = h.do("GET", "/api/v1/tapes/999", nil); rec.Code != 404 {
		t.Fatalf("missing: %d", rec.Code)
	}
}
