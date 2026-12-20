// Package jobs runs long-lived record / play / perf jobs: it persists their
// lifecycle, supports graceful stop and immediate cancel, stores per-second
// metrics and publishes live events.
package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"kassette/internal/store"
)

// Func is the body of a job. It must return when ctx is cancelled and should
// finish cleanly (and return nil) soon after c.Stopping() is closed.
// The returned summary is stored as the job report.
type Func func(ctx context.Context, c *Control) (summary any, err error)

// Spec describes a job to start.
type Spec struct {
	Type         store.JobType
	Params       any
	ConnectionID int64
	TapeID       int64
	MixtapeID    int64
	CreatedBy    string
}

// ErrNotRunning is returned when stopping/cancelling a job that is not running.
var ErrNotRunning = errors.New("job is not running")

// cancel causes, used to pick the final status.
var (
	errCancelled   = errors.New("cancelled by user")
	errInterrupted = errors.New("interrupted: server shutting down")
)

// Observer sees job lifecycle events (metrics). Calls must not block.
type Observer interface {
	JobStarted(j store.Job)
	JobSample(j store.Job, sample any)
	JobFinished(j store.Job, summary any)
}

// Runner owns all running jobs of the process.
type Runner struct {
	store store.Store
	bus   *Bus
	log   *slog.Logger
	obs   Observer

	mu      sync.Mutex
	running map[int64]*handle
	closed  bool
	wg      sync.WaitGroup
}

type handle struct {
	mu       sync.Mutex // guards finished and serializes status writes with Stop
	finished bool
	cancel   context.CancelCauseFunc
	stopOnce sync.Once
	stopping chan struct{}
	done     chan struct{}
}

// NewRunner creates a runner.
func NewRunner(s store.Store, bus *Bus, log *slog.Logger) *Runner {
	if log == nil {
		log = slog.Default()
	}
	return &Runner{store: s, bus: bus, log: log, running: map[int64]*handle{}}
}

// SetObserver installs o; call before the first Start.
func (r *Runner) SetObserver(o Observer) { r.obs = o }

// Bus returns the event bus.
func (r *Runner) Bus() *Bus { return r.bus }

// Recover marks jobs and tapes left over from a previous process as
// interrupted. Call once at startup before starting new jobs.
func (r *Runner) Recover(ctx context.Context) error {
	n, err := r.store.Jobs().MarkInterrupted(ctx)
	if err != nil {
		return fmt.Errorf("mark interrupted jobs: %w", err)
	}
	t, err := r.store.Tapes().MarkInterrupted(ctx)
	if err != nil {
		return fmt.Errorf("mark interrupted tapes: %w", err)
	}
	if n > 0 || t > 0 {
		r.log.Warn("recovered from unclean stop", "jobs_interrupted", n, "tapes_incomplete", t)
	}
	return nil
}

// Start persists the job and runs fn in a goroutine.
func (r *Runner) Start(spec Spec, fn Func) (store.Job, error) {
	params, err := json.Marshal(spec.Params)
	if err != nil {
		return store.Job{}, fmt.Errorf("encode params: %w", err)
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return store.Job{}, errors.New("server is shutting down")
	}
	r.mu.Unlock()

	j, err := r.store.Jobs().Create(context.Background(), store.Job{
		Type: spec.Type, Status: store.JobPending, Params: params, ConnectionID: spec.ConnectionID,
		TapeID: spec.TapeID, MixtapeID: spec.MixtapeID, CreatedBy: spec.CreatedBy,
	})
	if err != nil {
		return j, err
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	h := &handle{cancel: cancel, stopping: make(chan struct{}), done: make(chan struct{})}

	r.mu.Lock()
	r.running[j.ID] = h
	r.wg.Add(1)
	r.mu.Unlock()

	now := time.Now().UTC()
	running := store.JobRunning
	if j, err = r.store.Jobs().Update(ctx, j.ID, store.JobUpdate{Status: &running, StartedAt: &now}); err != nil {
		r.finishBookkeeping(j.ID, h)
		cancel(nil)
		return j, err
	}
	r.publishStatus(j)
	if r.obs != nil {
		r.obs.JobStarted(j)
	}
	r.log.Info("job started", "id", j.ID, "type", j.Type, "by", j.CreatedBy)

	go r.run(ctx, j, h, fn)
	return j, nil
}

func (r *Runner) run(ctx context.Context, j store.Job, h *handle, fn Func) {
	defer r.finishBookkeeping(j.ID, h)
	c := &Control{runner: r, jobID: j.ID, job: j, stopping: h.stopping}

	var (
		summary any
		err     error
	)
	func() {
		defer func() {
			if p := recover(); p != nil {
				err = fmt.Errorf("panic: %v", p)
			}
		}()
		summary, err = fn(ctx, c)
	}()

	status := store.JobSucceeded
	errMsg := ""
	switch cause := context.Cause(ctx); {
	case errors.Is(cause, errInterrupted):
		status, errMsg = store.JobInterrupted, cause.Error()
	case errors.Is(cause, errCancelled):
		status, errMsg = store.JobCancelled, cause.Error()
	case err != nil:
		status, errMsg = store.JobFailed, err.Error()
	}
	if err != nil && status != store.JobFailed && !errors.Is(err, context.Canceled) {
		errMsg = err.Error()
	}

	u := store.JobUpdate{Status: &status, Error: &errMsg}
	fin := time.Now().UTC()
	u.FinishedAt = &fin
	if summary != nil {
		if b, mErr := json.Marshal(summary); mErr == nil {
			u.Summary = b
		}
	}
	// Use a fresh context: the job context may already be cancelled.
	upCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h.mu.Lock()
	h.finished = true
	final, uErr := r.store.Jobs().Update(upCtx, j.ID, u)
	h.mu.Unlock()
	if uErr != nil {
		r.log.Error("job: save final status", "id", j.ID, "err", uErr)
		final = j
		final.Status = status
	}
	r.publishStatus(final)
	if r.obs != nil {
		r.obs.JobFinished(final, summary)
	}
	r.log.Info("job finished", "id", j.ID, "type", j.Type, "status", status, "err", errMsg)
}

func (r *Runner) finishBookkeeping(id int64, h *handle) {
	r.mu.Lock()
	delete(r.running, id)
	r.mu.Unlock()
	close(h.done)
	r.wg.Done()
}

func (r *Runner) publishStatus(j store.Job) {
	if r.bus != nil {
		r.bus.Publish(Event{JobID: j.ID, Type: EventStatus, Data: j})
	}
}

func (r *Runner) get(id int64) (*handle, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	h, ok := r.running[id]
	return h, ok
}

// Stop asks a job to finish gracefully (a recording keeps its data as complete).
func (r *Runner) Stop(id int64) error {
	h, ok := r.get(id)
	if !ok {
		return ErrNotRunning
	}
	first := false
	h.stopOnce.Do(func() { close(h.stopping); first = true })
	if first {
		h.mu.Lock()
		defer h.mu.Unlock()
		if !h.finished {
			st := store.JobStopping
			if j, err := r.store.Jobs().Update(context.Background(), id, store.JobUpdate{Status: &st}); err == nil {
				r.publishStatus(j)
			}
		}
	}
	return nil
}

// Cancel aborts a job immediately.
func (r *Runner) Cancel(id int64) error {
	h, ok := r.get(id)
	if !ok {
		return ErrNotRunning
	}
	h.cancel(errCancelled)
	return nil
}

// StopAll cancels every running job and returns how many were cancelled.
func (r *Runner) StopAll() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, h := range r.running {
		h.cancel(errCancelled)
	}
	return len(r.running)
}

// Running returns the ids of running jobs.
func (r *Runner) Running() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	ids := make([]int64, 0, len(r.running))
	for id := range r.running {
		ids = append(ids, id)
	}
	return ids
}

// Wait blocks until the job finishes or ctx is done.
func (r *Runner) Wait(ctx context.Context, id int64) error {
	h, ok := r.get(id)
	if !ok {
		return nil
	}
	select {
	case <-h.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown refuses new jobs, interrupts running ones and waits for them to
// flush and record their final status (or until ctx expires).
func (r *Runner) Shutdown(ctx context.Context) error {
	r.mu.Lock()
	r.closed = true
	for _, h := range r.running {
		h.cancel(errInterrupted)
	}
	r.mu.Unlock()
	done := make(chan struct{})
	go func() { r.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("jobs did not stop in time: %w", ctx.Err())
	}
}

// ---------------------------------------------------------------- control

// Control is handed to a running job.
type Control struct {
	runner   *Runner
	jobID    int64
	job      store.Job // as started (for the observer)
	stopping chan struct{}
}

// JobID returns the job id.
func (c *Control) JobID() int64 { return c.jobID }

// Stopping is closed when the user asks for a graceful stop.
func (c *Control) Stopping() <-chan struct{} { return c.stopping }

// SetTapeID records the tape a job produced or uses.
func (c *Control) SetTapeID(id int64) {
	if j, err := c.runner.store.Jobs().Update(context.Background(), c.jobID, store.JobUpdate{TapeID: &id}); err == nil {
		c.runner.publishStatus(j)
	}
}

// Sample persists a per-second metrics sample and publishes it live.
func (c *Control) Sample(t time.Time, sample any) {
	b, err := json.Marshal(sample)
	if err != nil {
		return
	}
	if err := c.runner.store.Jobs().AddMetric(context.Background(), c.jobID, store.MetricSample{T: t.Unix(), Sample: b}); err != nil {
		c.runner.log.Warn("job: save metric", "id", c.jobID, "err", err)
	}
	if c.runner.bus != nil {
		c.runner.bus.Publish(Event{JobID: c.jobID, Type: EventSample, Data: json.RawMessage(b)})
	}
	if c.runner.obs != nil {
		c.runner.obs.JobSample(c.job, sample)
	}
}

// Logf publishes a log line for the job (and writes it to the server log).
func (c *Control) Logf(level, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	c.runner.log.Info("job: "+msg, "id", c.jobID, "level", level)
	if c.runner.bus != nil {
		c.runner.bus.Publish(Event{JobID: c.jobID, Type: EventLog, Data: LogLine{T: time.Now().UnixMilli(), Level: level, Msg: msg}})
	}
}
