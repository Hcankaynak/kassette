package jobs

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"kassette/internal/store"
	"kassette/internal/store/sqlite"
)

func newRunner(t *testing.T) (*Runner, store.Store) {
	db, err := sqlite.Open(context.Background(), filepath.Join(t.TempDir(), "k.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return NewRunner(db, NewBus(), nil), db
}

func waitStatus(t *testing.T, s store.Store, id int64, want store.JobStatus) store.Job {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		j, _ := s.Jobs().Get(context.Background(), id)
		if j.Status == want {
			return j
		}
		time.Sleep(10 * time.Millisecond)
	}
	j, _ := s.Jobs().Get(context.Background(), id)
	t.Fatalf("job %d status %s, want %s", id, j.Status, want)
	return j
}

// blockingJob runs until stopped (returns summary) or cancelled.
func blockingJob(ctx context.Context, c *Control) (any, error) {
	c.Sample(time.Now(), map[string]int{"n": 1})
	select {
	case <-c.Stopping():
		return map[string]string{"stopped_by": "user"}, nil
	case <-ctx.Done():
		return map[string]string{"partial": "yes"}, ctx.Err()
	}
}

func TestSucceedAndFail(t *testing.T) {
	r, s := newRunner(t)
	j, err := r.Start(Spec{Type: store.JobRecord, Params: map[string]int{"a": 1}, CreatedBy: "t"},
		func(context.Context, *Control) (any, error) { return map[string]int{"records": 3}, nil })
	if err != nil {
		t.Fatal(err)
	}
	got := waitStatus(t, s, j.ID, store.JobSucceeded)
	if string(got.Summary) != `{"records":3}` || got.FinishedAt == nil || got.StartedAt == nil {
		t.Fatalf("%+v", got)
	}
	j, _ = r.Start(Spec{Type: store.JobRecord}, func(context.Context, *Control) (any, error) { return nil, errors.New("boom") })
	if got = waitStatus(t, s, j.ID, store.JobFailed); got.Error != "boom" {
		t.Fatalf("error = %q", got.Error)
	}
	j, _ = r.Start(Spec{Type: store.JobRecord}, func(context.Context, *Control) (any, error) { panic("oops") })
	if got = waitStatus(t, s, j.ID, store.JobFailed); got.Error != "panic: oops" {
		t.Fatalf("error = %q", got.Error)
	}
}

func TestStopCancelAndEvents(t *testing.T) {
	r, s := newRunner(t)
	all, unsubAll := r.Bus().Subscribe(0)
	defer unsubAll()

	j, _ := r.Start(Spec{Type: store.JobRecord}, blockingJob)
	evs, unsub := r.Bus().Subscribe(j.ID)
	defer unsub()
	if err := r.Stop(j.ID); err != nil {
		t.Fatal(err)
	}
	r.Stop(j.ID) // idempotent
	got := waitStatus(t, s, j.ID, store.JobSucceeded)
	if string(got.Summary) != `{"stopped_by":"user"}` {
		t.Fatalf("summary %s", got.Summary)
	}
	if err := r.Stop(j.ID); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("want ErrNotRunning, got %v", err)
	}
	sawStopping, sawFinal := false, false
	timeout := time.After(2 * time.Second)
	for !(sawStopping && sawFinal) {
		select {
		case e := <-evs:
			if e.Type == EventStatus {
				switch e.Data.(store.Job).Status {
				case store.JobStopping:
					sawStopping = true
				case store.JobSucceeded:
					sawFinal = true
				}
			}
		case <-timeout:
			t.Fatalf("events: stopping=%v final=%v", sawStopping, sawFinal)
		}
	}
	if len(all) == 0 {
		t.Fatal("global subscriber got no status events")
	}

	j2, _ := r.Start(Spec{Type: store.JobRecord}, blockingJob)
	r.Cancel(j2.ID)
	got = waitStatus(t, s, j2.ID, store.JobCancelled)
	if string(got.Summary) != `{"partial":"yes"}` || got.Error != "cancelled by user" {
		t.Fatalf("cancel kept summary? %+v", got)
	}
	ms, _ := s.Jobs().Metrics(context.Background(), j2.ID, 0)
	if len(ms) != 1 {
		t.Fatalf("metrics: %d", len(ms))
	}
}

func TestStopAllAndShutdown(t *testing.T) {
	r, s := newRunner(t)
	a, _ := r.Start(Spec{Type: store.JobPlay}, blockingJob)
	b, _ := r.Start(Spec{Type: store.JobPlay}, blockingJob)
	if n := r.StopAll(); n != 2 {
		t.Fatalf("stop all = %d", n)
	}
	waitStatus(t, s, a.ID, store.JobCancelled)
	waitStatus(t, s, b.ID, store.JobCancelled)

	c, _ := r.Start(Spec{Type: store.JobPlay}, blockingJob)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := r.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Jobs().Get(context.Background(), c.ID); got.Status != store.JobInterrupted {
		t.Fatalf("status %s", got.Status)
	}
	if _, err := r.Start(Spec{Type: store.JobPlay}, blockingJob); err == nil {
		t.Fatal("start after shutdown accepted")
	}
}

func TestRecover(t *testing.T) {
	r, s := newRunner(t)
	ctx := context.Background()
	s.Jobs().Create(ctx, store.Job{Type: store.JobRecord, Status: store.JobRunning})
	tp, _ := s.Tapes().Create(ctx, store.Tape{Name: "x"})
	if err := r.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Tapes().Get(ctx, tp.ID); got.Status != store.TapeIncomplete {
		t.Fatalf("tape %s", got.Status)
	}
}
