package store

import (
	"context"
	"encoding/json"
	"time"
)

// JobType names the kind of work a job does.
type JobType string

const (
	JobRecord JobType = "record"
	JobPlay   JobType = "play"
	JobPerf   JobType = "perf"
	JobExport JobType = "export"
	JobImport JobType = "import"
)

// JobStatus is the lifecycle state of a job.
type JobStatus string

const (
	JobPending     JobStatus = "pending"
	JobRunning     JobStatus = "running"
	JobStopping    JobStatus = "stopping"
	JobSucceeded   JobStatus = "succeeded"
	JobFailed      JobStatus = "failed"
	JobCancelled   JobStatus = "cancelled"
	JobInterrupted JobStatus = "interrupted"
)

// Terminal reports whether the status is final.
func (s JobStatus) Terminal() bool {
	switch s {
	case JobSucceeded, JobFailed, JobCancelled, JobInterrupted:
		return true
	}
	return false
}

// Job is one record / play / perf / export / import run.
type Job struct {
	ID           int64           `json:"id"`
	Type         JobType         `json:"type"`
	Status       JobStatus       `json:"status"`
	Params       json.RawMessage `json:"params"`
	ConnectionID int64           `json:"connection_id,omitempty"`
	TapeID       int64           `json:"tape_id,omitempty"`
	MixtapeID    int64           `json:"mixtape_id,omitempty"`
	CreatedBy    string          `json:"created_by"`
	Error        string          `json:"error,omitempty"`
	Summary      json.RawMessage `json:"summary,omitempty"`
	CreatedAt    time.Time       `json:"created_at"`
	StartedAt    *time.Time      `json:"started_at,omitempty"`
	FinishedAt   *time.Time      `json:"finished_at,omitempty"`
}

// JobFilter filters job listings.
type JobFilter struct {
	Type   JobType
	Status JobStatus
	Limit  int
	Before int64 // id cursor, exclusive; 0 = newest
}

// JobUpdate changes mutable job fields; nil fields are left unchanged.
type JobUpdate struct {
	Status     *JobStatus
	TapeID     *int64
	Error      *string
	Summary    json.RawMessage
	StartedAt  *time.Time
	FinishedAt *time.Time
}

// MetricSample is one per-second metrics snapshot of a job.
type MetricSample struct {
	T      int64           `json:"t"` // unix seconds
	Sample json.RawMessage `json:"sample"`
}

// JobRepo persists jobs and their metrics.
type JobRepo interface {
	Create(ctx context.Context, j Job) (Job, error)
	Get(ctx context.Context, id int64) (Job, error)
	List(ctx context.Context, f JobFilter) ([]Job, error)
	Update(ctx context.Context, id int64, u JobUpdate) (Job, error)
	AddMetric(ctx context.Context, jobID int64, s MetricSample) error
	Metrics(ctx context.Context, jobID int64, sinceT int64) ([]MetricSample, error)
	// MarkInterrupted sets every non-terminal job to "interrupted" (startup recovery).
	MarkInterrupted(ctx context.Context) (int64, error)
}
