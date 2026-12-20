package engine

import (
	"testing"
	"time"
)

func TestScheduleSendAt(t *testing.T) {
	start := time.UnixMilli(1_000_000)
	s := Schedule{Start: start, Speed: 1, Ts0Ms: 500, SpanMs: 1000, GapMs: 250}
	cases := []struct {
		speed float64
		loop  int
		ts    int64
		want  time.Duration
	}{
		{1, 0, 500, 0},
		{1, 0, 1500, time.Second},
		{1, 1, 500, 1250 * time.Millisecond}, // second loop: one period later
		{1, 2, 1000, 2*1250*time.Millisecond + 500*time.Millisecond},
		{10, 0, 1500, 100 * time.Millisecond}, // 10× faster
		{10, 1, 500, 125 * time.Millisecond},
		{0.5, 0, 1000, time.Second}, // half speed
		{0, 3, 1500, 0},             // max: never wait
	}
	for _, c := range cases {
		s.Speed = c.speed
		if got := s.SendAt(c.loop, c.ts).Sub(start); got != c.want {
			t.Errorf("speed %v loop %d ts %d: got %v want %v", c.speed, c.loop, c.ts, got, c.want)
		}
	}
	s.Speed = 4
	if got := s.LoopDuration(); got != 312500*time.Microsecond {
		t.Errorf("loop duration %v", got)
	}
}

func TestScheduleTimestamp(t *testing.T) {
	start := time.UnixMilli(10_000_000)
	now := time.UnixMilli(10_000_777)
	s := Schedule{Start: start, Speed: 10, Ts0Ms: 500, SpanMs: 1000, GapMs: 100}

	s.Mode = TsOriginal
	if got := s.Timestamp(3, 900, now); got != 900 {
		t.Errorf("original: %d", got)
	}
	s.Mode = TsShift
	// The first message is stamped "start"; gaps are kept in recorded time,
	// whatever the speed; each loop continues one period later.
	for _, c := range []struct {
		loop int
		ts   int64
		want int64
	}{{0, 500, 10_000_000}, {0, 1500, 10_001_000}, {1, 500, 10_001_100}, {2, 700, 10_002_400}} {
		if got := s.Timestamp(c.loop, c.ts, now); got != c.want {
			t.Errorf("shift loop %d ts %d: got %d want %d", c.loop, c.ts, got, c.want)
		}
	}
	s.Mode = TsSendTime
	if got := s.Timestamp(0, 500, now); got != now.UnixMilli() {
		t.Errorf("send_time: %d", got)
	}
}

func TestScheduleMaxLead(t *testing.T) {
	s := Schedule{Start: time.Now(), Speed: 1, SpanMs: 3_600_000, Mode: TsShift}
	if got := s.MaxLeadMs(5); got != 0 {
		t.Errorf("speed 1 never runs ahead, got %d", got)
	}
	s.Speed = 2
	if got := s.MaxLeadMs(1); got != 1_800_000 {
		t.Errorf("2× over one hour: %d", got)
	}
	s.Speed = 0
	if got := s.MaxLeadMs(2); got != 7_200_000 {
		t.Errorf("max speed, two loops: %d", got)
	}
	s.Mode = TsOriginal
	if s.MaxLeadMs(9) != 0 {
		t.Error("only shift mode has a lead")
	}
}
