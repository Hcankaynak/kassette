package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"kassette/internal/kafkax"
	"kassette/internal/store"
)

// StartMode selects where a recording starts in each partition.
type StartMode string

const (
	StartLatest    StartMode = "latest"    // only new messages
	StartEarliest  StartMode = "earliest"  // from the log start
	StartTimestamp StartMode = "timestamp" // first offset with timestamp >= FromMs
)

// RecordStop lists stop conditions; the first one reached ends the recording.
// With none set, the recording runs until stopped manually.
type RecordStop struct {
	// AtEnd stops each partition at its end offset as of the recording start.
	AtEnd bool `json:"at_end,omitempty"`
	// ToMs stops at this record timestamp (exclusive). In the past it becomes
	// a per-partition offset bound; in the future the recording runs until
	// then and drops records stamped at or after it.
	ToMs int64 `json:"to_ms,omitempty"`
	// MaxMessages stops after this many messages in total.
	MaxMessages int64 `json:"max_messages,omitempty"`
	// DurationMs stops after this much wall-clock time.
	DurationMs int64 `json:"duration_ms,omitempty"`
}

// RecordParams describes a recording.
type RecordParams struct {
	ConnectionID int64      `json:"connection_id"`
	Name         string     `json:"name"`
	Description  string     `json:"description,omitempty"`
	Tags         []string   `json:"tags,omitempty"`
	Topics       []string   `json:"topics,omitempty"`
	TopicRegex   string     `json:"topic_regex,omitempty"`
	Start        StartMode  `json:"start"`
	FromMs       int64      `json:"from_ms,omitempty"`
	Stop         RecordStop `json:"stop"`
}

// Validate checks the parameters. now is used for time-window checks.
func (p *RecordParams) Validate(now time.Time) error {
	ve := func(f, m string) error { return &store.ValidationError{Field: f, Message: m} }
	p.Name = strings.TrimSpace(p.Name)
	if p.Name == "" {
		return ve("name", "is required")
	}
	var topics []string
	for _, t := range p.Topics {
		if t = strings.TrimSpace(t); t != "" {
			topics = append(topics, t)
		}
	}
	p.Topics = topics
	p.TopicRegex = strings.TrimSpace(p.TopicRegex)
	if (len(p.Topics) == 0) == (p.TopicRegex == "") {
		return ve("topics", "choose topics or a topic regex (not both)")
	}
	if p.TopicRegex != "" {
		if _, err := kafkax.TopicMatcher(p.TopicRegex, true); err != nil {
			return ve("topic_regex", err.Error())
		}
	}
	if p.Start == "" {
		p.Start = StartLatest
	}
	switch p.Start {
	case StartLatest, StartEarliest:
		p.FromMs = 0
	case StartTimestamp:
		if p.FromMs <= 0 {
			return ve("from_ms", "is required when starting from a timestamp")
		}
	default:
		return ve("start", "must be latest, earliest or timestamp")
	}
	s := p.Stop
	if s.ToMs < 0 || s.MaxMessages < 0 || s.DurationMs < 0 {
		return ve("stop", "values must not be negative")
	}
	if s.ToMs > 0 && p.FromMs > 0 && s.ToMs <= p.FromMs {
		return ve("stop.to_ms", "must be after the start time")
	}
	if p.Start == StartLatest && s.AtEnd {
		return ve("stop.at_end", `starting at "latest" and stopping at the current end records nothing`)
	}
	if p.Start == StartLatest && s.ToMs > 0 && s.ToMs <= now.UnixMilli() {
		return ve("stop.to_ms", `is in the past, but the recording starts at "latest"`)
	}
	return nil
}

// RecordSample is the per-second progress report.
type RecordSample struct {
	ElapsedMs       int64                 `json:"elapsed_ms"`
	Records         int64                 `json:"records"`
	Bytes           int64                 `json:"bytes"`
	Rate            float64               `json:"rate"`      // messages/s over the last interval
	ByteRate        float64               `json:"byte_rate"` // bytes/s over the last interval
	Topics          map[string]TopicCount `json:"topics"`
	PartitionsDone  int                   `json:"partitions_done"`
	PartitionsTotal int                   `json:"partitions_total"`
	Bounded         bool                  `json:"bounded"` // every partition has an end offset
}

// TopicCount is a per-topic counter.
type TopicCount struct {
	Records int64 `json:"records"`
	Bytes   int64 `json:"bytes"`
}

// RecordSummary is the final report of a recording.
type RecordSummary struct {
	TapeID     int64                 `json:"tape_id"`
	TapeName   string                `json:"tape_name"`
	Records    int64                 `json:"records"`
	Bytes      int64                 `json:"bytes"`
	Topics     map[string]TopicCount `json:"topics"`
	Partitions int                   `json:"partitions"`
	StoppedBy  string                `json:"stopped_by"` // end | to_time | max_messages | duration | user | cancelled | error
	TsMinMs    int64                 `json:"ts_min_ms,omitempty"`
	TsMaxMs    int64                 `json:"ts_max_ms,omitempty"`
	DurationMs int64                 `json:"duration_ms"`
}

// Recorder records topics into a tape.
type Recorder struct {
	Store store.Store
	Log   *slog.Logger

	// Tuning; zero values pick defaults.
	FlushEvery    int           // messages per transaction (default 5000)
	FlushInterval time.Duration // max time between flushes (default 250ms)
	IdleFinish    time.Duration // bounded recordings finish after this much silence (default 5s)
	Now           func() time.Time
}

type tp struct {
	topic     string
	partition int32
}

type partState struct {
	start int64
	bound int64 // -1 = unbounded
	done  bool
}

func (r *Recorder) defaults() {
	if r.FlushEvery <= 0 {
		r.FlushEvery = 5000
	}
	if r.FlushInterval <= 0 {
		r.FlushInterval = 250 * time.Millisecond
	}
	if r.IdleFinish <= 0 {
		r.IdleFinish = 5 * time.Second
	}
	if r.Now == nil {
		r.Now = time.Now
	}
	if r.Log == nil {
		r.Log = slog.Default()
	}
}

// ResolveTopics returns the topics to record with their partition ids.
func ResolveTopics(ctx context.Context, adm *kadm.Client, names []string, regex string) (map[string][]int32, error) {
	var (
		td  kadm.TopicDetails
		err error
	)
	if regex != "" {
		td, err = adm.ListTopics(ctx)
	} else {
		td, err = adm.ListTopics(ctx, names...)
	}
	if err != nil {
		return nil, kafkax.FriendlyError(err)
	}
	match := func(string) bool { return true }
	if regex != "" {
		if match, err = kafkax.TopicMatcher(regex, true); err != nil {
			return nil, err
		}
	}
	out := map[string][]int32{}
	var missing []string
	for _, name := range names {
		if d, ok := td[name]; !ok || d.Err != nil {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("topics not found: %s", strings.Join(missing, ", "))
	}
	for name, d := range td {
		if d.Err != nil || d.IsInternal || strings.HasPrefix(name, "__") && regex != "" || !match(name) {
			continue
		}
		ps := make([]int32, 0, len(d.Partitions))
		for p := range d.Partitions {
			ps = append(ps, p)
		}
		sort.Slice(ps, func(i, j int) bool { return ps[i] < ps[j] })
		out[name] = ps
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no topics match %q", regex)
	}
	return out, nil
}

// planOffsets computes start offsets and end bounds per partition.
func (r *Recorder) planOffsets(ctx context.Context, adm *kadm.Client, p RecordParams, parts map[string][]int32) (map[tp]*partState, error) {
	topics := make([]string, 0, len(parts))
	for t := range parts {
		topics = append(topics, t)
	}
	lookup := func(lo kadm.ListedOffsets, what string) (map[tp]int64, error) {
		m := map[tp]int64{}
		var firstErr error
		lo.Each(func(o kadm.ListedOffset) {
			if o.Err != nil && firstErr == nil {
				firstErr = fmt.Errorf("%s offsets for %s[%d]: %w", what, o.Topic, o.Partition, o.Err)
			}
			m[tp{o.Topic, o.Partition}] = o.Offset
		})
		return m, firstErr
	}
	startLO, err := adm.ListStartOffsets(ctx, topics...)
	if err != nil {
		return nil, kafkax.FriendlyError(err)
	}
	endLO, err := adm.ListEndOffsets(ctx, topics...)
	if err != nil {
		return nil, kafkax.FriendlyError(err)
	}
	starts, err := lookup(startLO, "start")
	if err != nil {
		return nil, err
	}
	ends, err := lookup(endLO, "end")
	if err != nil {
		return nil, err
	}
	var fromOffs, toOffs map[tp]int64
	if p.Start == StartTimestamp {
		lo, err := adm.ListOffsetsAfterMilli(ctx, p.FromMs, topics...)
		if err != nil {
			return nil, kafkax.FriendlyError(err)
		}
		if fromOffs, err = lookup(lo, "timestamp"); err != nil {
			return nil, err
		}
	}
	if to := p.Stop.ToMs; to > 0 && to <= r.Now().UnixMilli() {
		lo, err := adm.ListOffsetsAfterMilli(ctx, to, topics...)
		if err != nil {
			return nil, kafkax.FriendlyError(err)
		}
		if toOffs, err = lookup(lo, "timestamp"); err != nil {
			return nil, err
		}
	}

	plan := map[tp]*partState{}
	for t, ps := range parts {
		for _, pid := range ps {
			k := tp{t, pid}
			st := &partState{bound: -1}
			switch p.Start {
			case StartEarliest:
				st.start = starts[k]
			case StartLatest:
				st.start = ends[k]
			case StartTimestamp:
				st.start = fromOffs[k]
				if st.start < starts[k] {
					st.start = starts[k]
				}
			}
			if p.Stop.AtEnd {
				st.bound = ends[k]
			}
			if toOffs != nil {
				if b := toOffs[k]; st.bound < 0 || b < st.bound {
					st.bound = b
				}
			}
			st.done = st.bound >= 0 && st.start >= st.bound
			plan[k] = st
		}
	}
	return plan, nil
}

// Run records according to p from conn into a new tape.
func (r *Recorder) Run(ctx context.Context, conn store.Connection, p RecordParams, ctl Controller) (RecordSummary, error) {
	r.defaults()
	started := r.Now()
	sum := RecordSummary{Topics: map[string]TopicCount{}}
	if err := p.Validate(started); err != nil {
		return sum, err
	}

	adm, err := kafkax.NewAdmin(conn)
	if err != nil {
		return sum, err
	}
	actx, cancel := context.WithTimeout(ctx, 30*time.Second)
	parts, err := ResolveTopics(actx, adm.Kadm(), p.Topics, p.TopicRegex)
	if err == nil {
		var plan map[tp]*partState
		plan, err = r.planOffsets(actx, adm.Kadm(), p, parts)
		cancel()
		adm.Close()
		if err != nil {
			return sum, err
		}
		return r.record(ctx, conn, p, ctl, parts, plan, started)
	}
	cancel()
	adm.Close()
	return sum, err
}

func (r *Recorder) record(ctx context.Context, conn store.Connection, p RecordParams, ctl Controller,
	parts map[string][]int32, plan map[tp]*partState, started time.Time) (RecordSummary, error) {

	sum := RecordSummary{Topics: map[string]TopicCount{}, Partitions: len(plan)}
	var tapeTopics []store.TapeTopic
	topicNames := make([]string, 0, len(parts))
	for t, ps := range parts {
		tapeTopics = append(tapeTopics, store.TapeTopic{Topic: t, Partitions: len(ps)})
		topicNames = append(topicNames, t)
		sum.Topics[t] = TopicCount{}
	}
	sort.Strings(topicNames)

	wctx := context.WithoutCancel(ctx) // writes must finish even when the job is cancelled
	tape, err := r.Store.Tapes().Create(wctx, store.Tape{
		Name: p.Name, Description: p.Description, Tags: p.Tags, Status: store.TapeRecording, Kind: store.KindRecorded,
		SourceConnID: conn.ID, SourceConnName: conn.Name,
	})
	if err != nil {
		return sum, err
	}
	sum.TapeID, sum.TapeName = tape.ID, tape.Name
	ctl.SetTapeID(tape.ID)
	w, err := r.Store.Tapes().NewWriter(wctx, tape.ID, tapeTopics)
	if err != nil {
		return sum, err
	}

	bounded := true
	assign := map[string]map[int32]kgo.Offset{}
	doneCount := 0
	for k, st := range plan {
		if st.bound < 0 {
			bounded = false
		}
		if st.done {
			doneCount++
			continue
		}
		if assign[k.topic] == nil {
			assign[k.topic] = map[int32]kgo.Offset{}
		}
		assign[k.topic][k.partition] = kgo.NewOffset().At(st.start)
	}
	ctl.Logf("info", "recording %d topic(s), %d partition(s): %s", len(parts), len(plan), strings.Join(topicNames, ", "))

	stoppedBy := ""
	finish := func(reason string, runErr error) (RecordSummary, error) {
		status := store.TapeComplete
		if reason == "cancelled" || reason == "error" {
			status = store.TapeIncomplete
		}
		final, cErr := w.Close(wctx, status)
		if cErr != nil && runErr == nil {
			runErr = cErr
		}
		sum.StoppedBy = reason
		sum.Records, sum.Bytes = final.RecordCount, final.SizeBytes
		sum.TsMinMs, sum.TsMaxMs = final.TsMinMs, final.TsMaxMs
		sum.DurationMs = r.Now().Sub(started).Milliseconds()
		ctl.Logf("info", "recording finished (%s): %d messages, %d bytes", reason, sum.Records, sum.Bytes)
		return sum, runErr
	}
	if bounded && doneCount == len(plan) {
		ctl.Logf("info", "nothing to record: every partition is already at its end bound")
		return finish("end", nil)
	}

	cl, err := kafkax.NewClient(conn,
		kgo.ConsumePartitions(assign), // direct assignment: no group, no commits
		kgo.FetchMaxWait(500*time.Millisecond),
		kgo.FetchIsolationLevel(kgo.ReadUncommitted()),
	)
	if err != nil {
		return finish("error", err)
	}
	defer cl.Close()

	var (
		buf          = make([]store.Message, 0, r.FlushEvery)
		total        int64
		bytes        int64
		lastFlush    = r.Now()
		lastSample   = r.Now()
		sampleRecs   int64
		sampleBytes  int64
		lastActivity = r.Now()
		toFuture     = p.Stop.ToMs > 0 && p.Stop.ToMs > started.UnixMilli()
	)
	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		if err := w.Append(wctx, buf); err != nil {
			return fmt.Errorf("write tape: %w", err)
		}
		buf = buf[:0]
		lastFlush = r.Now()
		return nil
	}
	markDone := func(k tp) {
		if st := plan[k]; !st.done {
			st.done = true
			doneCount++
			cl.PauseFetchPartitions(map[string][]int32{k.topic: {k.partition}})
		}
	}
	sample := func(now time.Time) {
		dt := now.Sub(lastSample).Seconds()
		if dt <= 0 {
			dt = 1
		}
		topics := make(map[string]TopicCount, len(sum.Topics))
		for k, v := range sum.Topics {
			topics[k] = v
		}
		ctl.Sample(now, RecordSample{
			ElapsedMs: now.Sub(started).Milliseconds(), Records: total, Bytes: bytes,
			Rate: float64(total-sampleRecs) / dt, ByteRate: float64(bytes-sampleBytes) / dt,
			Topics: topics, PartitionsDone: doneCount, PartitionsTotal: len(plan), Bounded: bounded,
		})
		lastSample, sampleRecs, sampleBytes = now, total, bytes
	}

	var durationDeadline, toDeadline time.Time
	if p.Stop.DurationMs > 0 {
		durationDeadline = started.Add(time.Duration(p.Stop.DurationMs) * time.Millisecond)
	}
	if toFuture {
		toDeadline = time.UnixMilli(p.Stop.ToMs).Add(time.Second) // grace for in-flight records
	}

	for stoppedBy == "" {
		select {
		case <-ctl.Stopping():
			stoppedBy = "user"
			continue
		default:
		}
		now := r.Now()
		switch {
		case !durationDeadline.IsZero() && !now.Before(durationDeadline):
			stoppedBy = "duration"
			continue
		case !toDeadline.IsZero() && !now.Before(toDeadline):
			stoppedBy = "to_time"
			continue
		}

		pctx, pcancel := context.WithTimeout(ctx, 250*time.Millisecond)
		fetches := cl.PollRecords(pctx, r.FlushEvery-len(buf))
		pcancel()
		if ctx.Err() != nil {
			stoppedBy = "cancelled"
			break
		}
		if fetches.IsClientClosed() {
			stoppedBy = "cancelled"
			break
		}
		for _, fe := range fetches.Errors() {
			if errors.Is(fe.Err, context.DeadlineExceeded) || errors.Is(fe.Err, context.Canceled) {
				continue
			}
			_ = flush()
			ctl.Logf("error", "fetch %s[%d]: %v", fe.Topic, fe.Partition, fe.Err)
			s, _ := finish("error", nil)
			return s, kafkax.FriendlyError(fmt.Errorf("fetch %s[%d]: %w", fe.Topic, fe.Partition, fe.Err))
		}

		fetches.EachPartition(func(fp kgo.FetchTopicPartition) {
			k := tp{fp.Topic, fp.Partition}
			st := plan[k]
			if st == nil {
				return
			}
			for _, rec := range fp.Records {
				if stoppedBy != "" || st.done {
					return
				}
				if st.bound >= 0 && rec.Offset >= st.bound {
					markDone(k)
					return
				}
				ts := rec.Timestamp.UnixMilli()
				if toFuture && ts >= p.Stop.ToMs {
					continue
				}
				m := store.Message{Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset,
					TimestampMs: ts, Key: rec.Key, Value: rec.Value}
				if len(rec.Headers) > 0 {
					m.Headers = make([]store.Header, len(rec.Headers))
					for i, h := range rec.Headers {
						m.Headers[i] = store.Header{Key: h.Key, Value: h.Value}
					}
				}
				buf = append(buf, m)
				sz := m.Size()
				total++
				bytes += sz
				tc := sum.Topics[rec.Topic]
				tc.Records++
				tc.Bytes += sz
				sum.Topics[rec.Topic] = tc
				lastActivity = r.Now()
				if st.bound >= 0 && rec.Offset+1 >= st.bound {
					markDone(k)
				}
				if p.Stop.MaxMessages > 0 && total >= p.Stop.MaxMessages {
					stoppedBy = "max_messages"
					return
				}
			}
		})

		now = r.Now()
		if len(buf) >= r.FlushEvery || now.Sub(lastFlush) >= r.FlushInterval {
			if err := flush(); err != nil {
				s, _ := finish("error", nil)
				return s, err
			}
		}
		if stoppedBy == "" && bounded {
			if doneCount == len(plan) {
				stoppedBy = "end"
			} else if now.Sub(lastActivity) >= r.IdleFinish {
				// Remaining partitions have no more records below their bound
				// (transaction markers or compaction gaps at the end).
				ctl.Logf("info", "no records for %s; %d partition(s) treated as finished", r.IdleFinish, len(plan)-doneCount)
				stoppedBy = "end"
			}
		}
		if now.Sub(lastSample) >= time.Second {
			sample(now)
		}
	}

	if err := flush(); err != nil {
		s, _ := finish("error", nil)
		return s, err
	}
	sample(r.Now())
	if stoppedBy == "cancelled" {
		return finish(stoppedBy, context.Cause(ctx))
	}
	return finish(stoppedBy, nil)
}
