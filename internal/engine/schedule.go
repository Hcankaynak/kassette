package engine

import (
	"time"
)

// TimestampMode says which timestamp a replayed record carries.
type TimestampMode string

const (
	// TsOriginal keeps the recorded timestamp.
	TsOriginal TimestampMode = "original"
	// TsShift moves the recording so its first message is stamped with the
	// play start time, keeping the recorded gaps between messages. Each
	// loop continues where the previous one ended (plus the loop gap).
	TsShift TimestampMode = "shift"
	// TsSendTime stamps each record with the time it is sent.
	TsSendTime TimestampMode = "send_time"
)

// Schedule maps recorded timestamps to send times and replay timestamps.
// It is pure: the player supplies the clock.
//
// Send times use an absolute schedule, so waiting errors never accumulate:
//
//	send_at(loop, ts) = start + ((ts − ts0) + loop × period) / speed
//	period            = span + gap
//
// where ts0 and span are the first timestamp and the time range of the
// source. Speed 0 means "as fast as possible": no waiting at all.
type Schedule struct {
	Start  time.Time
	Speed  float64 // 0 = max
	Ts0Ms  int64   // first timestamp of the source
	SpanMs int64   // last − first timestamp of the source
	GapMs  int64   // pause between loops (in recorded time)
	Mode   TimestampMode
}

// PeriodMs is the recorded time one loop takes, including the loop gap.
func (s Schedule) PeriodMs() int64 { return s.SpanMs + s.GapMs }

// offsetMs is the position of (loop, ts) in recorded time since ts0.
func (s Schedule) offsetMs(loop int, tsMs int64) int64 {
	return tsMs - s.Ts0Ms + int64(loop)*s.PeriodMs()
}

// SendAt returns when the record should be sent. With Speed 0 it returns
// Start: every record is due immediately.
func (s Schedule) SendAt(loop int, tsMs int64) time.Time {
	if s.Speed <= 0 {
		return s.Start
	}
	d := float64(s.offsetMs(loop, tsMs)) * float64(time.Millisecond) / s.Speed
	return s.Start.Add(time.Duration(d))
}

// Timestamp returns the timestamp (unix ms) the replayed record carries.
// now is the send time, used by TsSendTime.
func (s Schedule) Timestamp(loop int, tsMs int64, now time.Time) int64 {
	switch s.Mode {
	case TsShift:
		return s.Start.UnixMilli() + s.offsetMs(loop, tsMs)
	case TsSendTime:
		return now.UnixMilli()
	default:
		return tsMs
	}
}

// LoopDuration is the wall time one loop takes at this speed (0 at max speed).
func (s Schedule) LoopDuration() time.Duration {
	if s.Speed <= 0 {
		return 0
	}
	return time.Duration(float64(s.PeriodMs()) * float64(time.Millisecond) / s.Speed)
}

// MaxLeadMs is how far, at most, shifted timestamps run ahead of the wall
// clock when loops loops are played (loops 0 = one loop is reported).
// Brokers may reject records stamped too far in the future
// (log.message.timestamp.after.max.ms, one hour by default since Kafka 4.0).
func (s Schedule) MaxLeadMs(loops int) int64 {
	if s.Mode != TsShift {
		return 0
	}
	if loops < 1 {
		loops = 1
	}
	last := s.offsetMs(loops-1, s.Ts0Ms+s.SpanMs) // recorded offset of the last message
	if s.Speed <= 0 {
		return last
	}
	lead := float64(last) * (1 - 1/s.Speed)
	if lead < 0 {
		return 0
	}
	return int64(lead)
}
