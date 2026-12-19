// Package engine holds Kassette's record / play / perf logic. It has no HTTP
// knowledge: the web API (through the jobs runner) and the CLI both call it.
package engine

import "time"

// Controller is how a running engine operation talks to its host (a job in
// the web app, or the CLI). jobs.Control implements it.
type Controller interface {
	// Stopping is closed when a graceful stop is requested.
	Stopping() <-chan struct{}
	// Sample reports a per-second metrics snapshot.
	Sample(t time.Time, sample any)
	// Logf reports a human-readable event.
	Logf(level, format string, args ...any)
	// SetTapeID records which tape the operation produced or uses.
	SetTapeID(id int64)
}
