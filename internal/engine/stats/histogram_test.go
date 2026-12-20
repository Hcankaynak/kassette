package stats

import (
	"math"
	"sync"
	"testing"
	"time"
)

func TestBuckets(t *testing.T) {
	prev := -1
	for v := uint64(0); v < 1<<20; v += 7 {
		b := bucketOf(v)
		if b < prev {
			t.Fatalf("bucket not monotonic at %d", v)
		}
		prev = b
		if lo, hi := lowerBound(b), lowerBound(b+1); v < lo || v >= hi {
			t.Fatalf("%d not in bucket %d [%d,%d)", v, b, lo, hi)
		}
	}
	if b := bucketOf(math.MaxUint64); b >= numBuckets {
		t.Fatalf("max value bucket %d out of range", b)
	}
}

func TestQuantiles(t *testing.T) {
	var h Histogram
	for i := 1; i <= 1000; i++ {
		h.Record(time.Duration(i) * time.Millisecond)
	}
	s := h.Take(false)
	for _, c := range []struct{ q, want float64 }{{0.5, 500}, {0.95, 950}, {0.99, 990}} {
		got := s.Quantile(c.q)
		if math.Abs(got-c.want)/c.want > 0.04 {
			t.Errorf("q%.2f = %.1f, want ~%.0f", c.q, got, c.want)
		}
	}
	if (&Snapshot{}).Quantile(0.5) != 0 {
		t.Error("empty quantile should be 0")
	}
}

func TestTakeResetAndMerge(t *testing.T) {
	var h Histogram
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				h.Record(time.Duration(i) * time.Microsecond)
			}
		}()
	}
	wg.Wait()
	a := h.Take(true)
	if a.Count() != 8000 {
		t.Fatalf("count %d", a.Count())
	}
	h.Record(time.Second)
	b := h.Take(true)
	if b.Count() != 1 || h.Take(false).Count() != 0 {
		t.Fatal("reset did not empty the histogram")
	}
	a.Merge(b)
	if a.Count() != 8001 || a.Quantile(1) < 900 {
		t.Fatalf("merge: count %d max %.1f", a.Count(), a.Quantile(1))
	}
}
