package metrics

import (
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"kassette/internal/engine"
	"kassette/internal/jobs"
	"kassette/internal/store"
	"kassette/internal/store/sqlite"
)

func TestJobMetrics(t *testing.T) {
	db, err := sqlite.Open(context.Background(), filepath.Join(t.TempDir(), "k.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	m := New("test", db.Stats)
	r := jobs.NewRunner(db, nil, nil)
	r.SetObserver(m)

	release := make(chan struct{})
	j, _ := r.Start(jobs.Spec{Type: store.JobPlay}, func(ctx context.Context, c *jobs.Control) (any, error) {
		c.Sample(time.Now(), engine.PlaySample{Acked: 100, Bytes: 1000, Errors: 1})
		c.Sample(time.Now(), engine.PlaySample{Acked: 250, Bytes: 2500, Errors: 2})
		<-release
		return engine.PlaySummary{Acked: 300, Bytes: 3000, Errors: 2}, nil
	})
	// While running: counted from samples, and the gauge is up.
	deadline := time.Now().Add(5 * time.Second)
	for testutil.ToFloat64(m.messages.WithLabelValues(Replayed)) < 250 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if v := testutil.ToFloat64(m.running.WithLabelValues("play")); v != 1 {
		t.Fatalf("running %v", v)
	}
	close(release)
	_ = r.Wait(context.Background(), j.ID)

	if v := testutil.ToFloat64(m.messages.WithLabelValues(Replayed)); v != 300 {
		t.Fatalf("replayed %v, want 300 (samples + summary, no double count)", v)
	}
	if v := testutil.ToFloat64(m.bytes.WithLabelValues(Replayed)); v != 3000 {
		t.Fatalf("bytes %v", v)
	}
	if v := testutil.ToFloat64(m.errors); v != 2 {
		t.Fatalf("errors %v", v)
	}
	if v := testutil.ToFloat64(m.running.WithLabelValues("play")); v != 0 {
		t.Fatalf("running after %v", v)
	}
	if v := testutil.ToFloat64(m.finished.WithLabelValues("play", "succeeded")); v != 1 {
		t.Fatalf("finished %v", v)
	}

	// A failed import counts its transfer samples and the failure.
	j, _ = r.Start(jobs.Spec{Type: store.JobImport}, func(ctx context.Context, c *jobs.Control) (any, error) {
		c.Sample(time.Now(), engine.TransferSample{Rows: 40, Bytes: 400})
		return nil, errors.New("boom")
	})
	_ = r.Wait(context.Background(), j.ID)
	if v := testutil.ToFloat64(m.messages.WithLabelValues(Imported)); v != 40 {
		t.Fatalf("imported %v", v)
	}
	if v := testutil.ToFloat64(m.finished.WithLabelValues("import", "failed")); v != 1 {
		t.Fatalf("failed import %v", v)
	}

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body, _ := io.ReadAll(rec.Body)
	for _, want := range []string{
		`kassette_messages_total{direction="replayed"} 300`,
		`kassette_jobs_finished_total{status="succeeded",type="play"} 1`,
		`kassette_build_info{version="test"} 1`,
		"kassette_db_size_bytes ",
		"kassette_job_duration_seconds_count{type=\"play\"} 1",
		"go_goroutines ",
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("missing %q", want)
		}
	}
}
