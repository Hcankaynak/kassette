package jobs

import (
	"sync"
)

// EventType classifies job events.
type EventType string

const (
	EventStatus EventType = "status" // Data: store.Job
	EventSample EventType = "sample" // Data: the job's sample (JSON-marshalable)
	EventLog    EventType = "log"    // Data: LogLine
)

// Event is published to subscribers of a job (and to global subscribers).
type Event struct {
	JobID int64     `json:"job_id"`
	Type  EventType `json:"type"`
	Data  any       `json:"data"`
}

// LogLine is a human-readable job log entry.
type LogLine struct {
	T     int64  `json:"t"` // unix ms
	Level string `json:"level"`
	Msg   string `json:"msg"`
}

// Bus fans events out to subscribers. Slow subscribers drop events instead of
// blocking the job (a dropped sample is harmless; clients re-fetch on reconnect).
type Bus struct {
	mu   sync.Mutex
	next int
	subs map[int]sub
}

type sub struct {
	jobID int64 // 0 = all jobs, status events only
	ch    chan Event
}

// NewBus creates an empty bus.
func NewBus() *Bus { return &Bus{subs: map[int]sub{}} }

// Subscribe returns a channel of events for jobID (0 = status events of all
// jobs) and a cancel function that must be called.
func (b *Bus) Subscribe(jobID int64) (<-chan Event, func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	id := b.next
	b.next++
	ch := make(chan Event, 256)
	b.subs[id] = sub{jobID: jobID, ch: ch}
	return ch, func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if s, ok := b.subs[id]; ok {
			delete(b.subs, id)
			close(s.ch)
		}
	}
}

// Publish delivers e without blocking.
func (b *Bus) Publish(e Event) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, s := range b.subs {
		if s.jobID == e.JobID || (s.jobID == 0 && e.Type == EventStatus) {
			select {
			case s.ch <- e:
			default:
			}
		}
	}
}
