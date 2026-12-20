// Package stats holds lock-free counters and latency histograms that
// producers update on every send and a reporter reads once per second.
package stats

import (
	"math/bits"
	"sync/atomic"
	"time"
)

// subBits sets the precision: each power of two is split into 2^subBits
// buckets, so a reported percentile is within about 3% of the true value.
const (
	subBits    = 5
	subBuckets = 1 << subBits
	numBuckets = 64 * subBuckets
)

// Histogram records durations in microseconds into log-linear buckets.
// Record is safe for concurrent use and never blocks.
type Histogram struct {
	counts [numBuckets]atomic.Uint64
}

func bucketOf(v uint64) int {
	if v < subBuckets {
		return int(v)
	}
	exp := bits.Len64(v) - 1 // position of the top bit, >= subBits
	shift := exp - subBits
	sub := int(v>>uint(shift)) & (subBuckets - 1)
	return (shift+1)*subBuckets + sub
}

// lowerBound returns the smallest value that falls in bucket b.
func lowerBound(b int) uint64 {
	if b < subBuckets {
		return uint64(b)
	}
	shift := b/subBuckets - 1
	sub := uint64(b % subBuckets)
	return (subBuckets + sub) << uint(shift)
}

// Record adds one observation.
func (h *Histogram) Record(d time.Duration) {
	us := d.Microseconds()
	if us < 0 {
		us = 0
	}
	h.counts[bucketOf(uint64(us))].Add(1)
}

// Snapshot is a point-in-time copy of a histogram.
type Snapshot struct {
	counts [numBuckets]uint64
	total  uint64
}

// Take copies the counts. With reset, the histogram is emptied as it is
// read, so consecutive calls return disjoint intervals.
func (h *Histogram) Take(reset bool) *Snapshot {
	s := &Snapshot{}
	for i := range h.counts {
		var n uint64
		if reset {
			n = h.counts[i].Swap(0)
		} else {
			n = h.counts[i].Load()
		}
		s.counts[i] = n
		s.total += n
	}
	return s
}

// Merge adds o into s.
func (s *Snapshot) Merge(o *Snapshot) {
	for i, n := range o.counts {
		s.counts[i] += n
	}
	s.total += o.total
}

// Count is the number of observations.
func (s *Snapshot) Count() uint64 { return s.total }

// Quantile returns the q-th quantile (0..1) in milliseconds, using the
// midpoint of the bucket it falls in. It returns 0 when empty.
func (s *Snapshot) Quantile(q float64) float64 {
	if s.total == 0 {
		return 0
	}
	rank := uint64(q*float64(s.total-1)) + 1
	var seen uint64
	for b, n := range s.counts {
		seen += n
		if seen >= rank {
			lo := lowerBound(b)
			hi := lowerBound(b + 1)
			return float64(lo+hi) / 2 / 1000
		}
	}
	return 0
}

// Latency is the percentile summary used in job samples and reports.
type Latency struct {
	P50 float64 `json:"p50_ms"`
	P95 float64 `json:"p95_ms"`
	P99 float64 `json:"p99_ms"`
}

// Latency returns p50/p95/p99 in milliseconds.
func (s *Snapshot) Latency() Latency {
	return Latency{P50: s.Quantile(0.50), P95: s.Quantile(0.95), P99: s.Quantile(0.99)}
}
