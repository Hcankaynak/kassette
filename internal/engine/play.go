package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"kassette/internal/engine/stats"
	"kassette/internal/kafkax"
	"kassette/internal/store"
)

// Partitioning says how replayed records pick a target partition.
type Partitioning string

const (
	// PartKeep sends each record to its recorded partition number. The
	// target topic must have at least as many partitions as the source used.
	PartKeep Partitioning = "keep"
	// PartKey lets the producer hash the key (murmur2, like the Java client);
	// records without a key are spread by the sticky partitioner.
	PartKey Partitioning = "key"
)

// Compressions lists the accepted compression names.
var Compressions = []string{"none", "gzip", "snappy", "lz4", "zstd"}

// Upper bounds that keep a typo from starting an absurd job.
const (
	maxSpeed = 100_000
	maxLoops = 1_000_000
)

var topicNameRE = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,249}$`)

// PlayParams describes a replay.
type PlayParams struct {
	Source SourceRef `json:"source"`
	// ConnectionID is the saved target connection (checked by the API; the
	// CLI may play to an ad-hoc connection).
	ConnectionID int64 `json:"connection_id"`
	// TopicMap maps source topics to target topics; unmapped topics keep
	// their name.
	TopicMap map[string]string `json:"topic_map,omitempty"`
	// Speed multiplies the recorded pace: 1 = original timing, 10 = ten
	// times faster. Ignored with MaxSpeed. 0 means 1.
	Speed    float64 `json:"speed,omitempty"`
	MaxSpeed bool    `json:"max_speed,omitempty"`
	// Loops is how many times the source is played (0 means 1).
	Loops       int   `json:"loops,omitempty"`
	LoopForever bool  `json:"loop_forever,omitempty"`
	LoopGapMs   int64 `json:"loop_gap_ms,omitempty"` // pause between loops, in recorded time
	// Partitioning: keep (default) or key.
	Partitioning Partitioning `json:"partitioning,omitempty"`
	// Timestamps: original (default), shift or send_time.
	Timestamps  TimestampMode `json:"timestamps,omitempty"`
	Compression string        `json:"compression,omitempty"` // default lz4
}

// Validate normalizes and checks the parameters (not the connection).
func (p *PlayParams) Validate() error {
	ve := func(f, m string) error { return &store.ValidationError{Field: f, Message: m} }
	if err := p.Source.Validate(); err != nil {
		return err
	}
	tm := map[string]string{}
	for from, to := range p.TopicMap {
		from, to = strings.TrimSpace(from), strings.TrimSpace(to)
		if from == "" || to == "" || to == from {
			continue
		}
		if !topicNameRE.MatchString(to) {
			return ve("topic_map", fmt.Sprintf("%q is not a valid topic name (letters, digits, '.', '_' and '-', at most 249)", to))
		}
		tm[from] = to
	}
	p.TopicMap = tm
	if p.MaxSpeed {
		p.Speed = 0
	} else {
		if p.Speed == 0 {
			p.Speed = 1
		}
		if p.Speed < 0.01 || p.Speed > maxSpeed {
			return ve("speed", fmt.Sprintf("must be between 0.01 and %d (or choose max)", maxSpeed))
		}
	}
	if p.LoopForever {
		p.Loops = 0
	} else {
		if p.Loops == 0 {
			p.Loops = 1
		}
		if p.Loops < 1 || p.Loops > maxLoops {
			return ve("loops", fmt.Sprintf("must be between 1 and %d (or loop until stopped)", maxLoops))
		}
	}
	if p.LoopGapMs < 0 || p.LoopGapMs > 24*3600*1000 {
		return ve("loop_gap_ms", "must be between 0 and 24 hours")
	}
	switch p.Partitioning {
	case "":
		p.Partitioning = PartKeep
	case PartKeep, PartKey:
	default:
		return ve("partitioning", "must be keep or key")
	}
	switch p.Timestamps {
	case "":
		p.Timestamps = TsOriginal
	case TsOriginal, TsShift, TsSendTime:
	default:
		return ve("timestamps", "must be original, shift or send_time")
	}
	p.Compression = strings.ToLower(strings.TrimSpace(p.Compression))
	if p.Compression == "" {
		p.Compression = "lz4"
	}
	if _, err := compressionCodec(p.Compression); err != nil {
		return ve("compression", err.Error())
	}
	return nil
}

// Target returns the target topic for a source topic.
func (p *PlayParams) Target(topic string) string {
	if t, ok := p.TopicMap[topic]; ok {
		return t
	}
	return topic
}

// CheckTarget refuses connections that must not receive replayed data.
// Until the settings screen lands, prod connections are record-only.
func CheckTarget(conn store.Connection) error {
	if conn.Environment == store.EnvProd {
		return &store.ValidationError{Field: "connection_id",
			Message: fmt.Sprintf("%q is a prod connection: prod connections are record-only", conn.Name)}
	}
	return nil
}

func compressionCodec(name string) (kgo.CompressionCodec, error) {
	switch name {
	case "none":
		return kgo.NoCompression(), nil
	case "gzip":
		return kgo.GzipCompression(), nil
	case "snappy":
		return kgo.SnappyCompression(), nil
	case "lz4":
		return kgo.Lz4Compression(), nil
	case "zstd":
		return kgo.ZstdCompression(), nil
	}
	return kgo.CompressionCodec{}, fmt.Errorf("must be one of %s", strings.Join(Compressions, ", "))
}

// ---------------------------------------------------------------- preflight

// TopicCheck is the preflight result for one source topic.
type TopicCheck struct {
	Source           string `json:"source"`
	Target           string `json:"target"`
	Messages         int64  `json:"messages"`
	SourcePartitions int    `json:"source_partitions"` // partitions needed to keep partitions
	TargetPartitions int    `json:"target_partitions"` // -1 = topic does not exist
	Problem          string `json:"problem,omitempty"`
}

// Preflight lists, per source topic, where it goes and whether it can.
type Preflight struct {
	Topics []TopicCheck `json:"topics"`
	OK     bool         `json:"ok"`
	// Warnings do not block the replay.
	Warnings []string `json:"warnings,omitempty"`
}

// Err returns the preflight problems as one error, or nil.
func (pf Preflight) Err() error {
	var probs []string
	for _, t := range pf.Topics {
		if t.Problem != "" {
			probs = append(probs, t.Problem)
		}
	}
	if len(probs) == 0 {
		return nil
	}
	return &store.ValidationError{Field: "topic_map", Message: strings.Join(probs, "; ")}
}

// ErrKafka marks failures to talk to the target cluster (as opposed to
// invalid parameters), so callers can report them as such.
var ErrKafka = errors.New("kafka")

type kafkaErr struct{ err error }

func (e *kafkaErr) Error() string        { return e.err.Error() }
func (e *kafkaErr) Unwrap() error        { return e.err }
func (e *kafkaErr) Is(target error) bool { return target == ErrKafka }

// TargetLookup returns the partition count of each topic (-1 = missing).
type TargetLookup func(ctx context.Context, conn store.Connection, topics []string) (map[string]int, error)

// KafkaTargets is the TargetLookup used outside tests.
func KafkaTargets(ctx context.Context, conn store.Connection, topics []string) (map[string]int, error) {
	adm, err := kafkax.NewAdmin(conn)
	if err != nil {
		return nil, err
	}
	defer adm.Close()
	td, err := adm.Kadm().ListTopics(ctx, topics...)
	if err != nil {
		return nil, kafkax.FriendlyError(err)
	}
	out := make(map[string]int, len(topics))
	for _, t := range topics {
		d, ok := td[t]
		switch {
		case !ok || errors.Is(d.Err, kerr.UnknownTopicOrPartition):
			out[t] = -1
		case d.Err != nil:
			return nil, fmt.Errorf("topic %s: %w", t, kafkax.FriendlyError(d.Err))
		default:
			out[t] = len(d.Partitions)
		}
	}
	return out, nil
}

// RunPreflight checks every target topic of the source.
func RunPreflight(ctx context.Context, lookup TargetLookup, conn store.Connection, src *Source, p *PlayParams) (Preflight, error) {
	pf := Preflight{OK: true}
	targets := map[string]bool{}
	var names []string
	for _, t := range src.Topics {
		to := p.Target(t.Topic)
		if !targets[to] {
			targets[to] = true
			names = append(names, to)
		}
	}
	sort.Strings(names)
	parts, err := lookup(ctx, conn, names)
	if err != nil {
		return pf, &kafkaErr{fmt.Errorf("check target topics on %s: %w", conn.Name, err)}
	}
	fromCount := map[string]int{}
	for _, t := range src.Topics {
		fromCount[p.Target(t.Topic)]++
	}
	for _, t := range src.Topics {
		to := p.Target(t.Topic)
		c := TopicCheck{Source: t.Topic, Target: to, Messages: t.Count, SourcePartitions: t.Partitions, TargetPartitions: parts[to]}
		switch {
		case c.TargetPartitions < 0:
			c.Problem = fmt.Sprintf("target topic %q does not exist on %s", to, conn.Name)
		case p.Partitioning == PartKeep && c.TargetPartitions < t.Partitions:
			c.Problem = fmt.Sprintf("%q has %d partition(s) but %q uses %d: add partitions or hash by key",
				to, c.TargetPartitions, t.Topic, t.Partitions)
		}
		if c.Problem != "" {
			pf.OK = false
		}
		pf.Topics = append(pf.Topics, c)
	}
	for to, n := range fromCount {
		if n > 1 {
			pf.Warnings = append(pf.Warnings, fmt.Sprintf("%d source topics are merged into %q", n, to))
		}
	}
	sort.Strings(pf.Warnings)
	return pf, nil
}

// ---------------------------------------------------------------- dry run

// DryRunMessage is one record exactly as it would be sent.
type DryRunMessage struct {
	Loop            int            `json:"loop"` // 1-based
	TapeID          int64          `json:"tape_id"`
	Seq             int64          `json:"seq"`
	SourceTopic     string         `json:"source_topic"`
	SourcePartition int32          `json:"source_partition"`
	Topic           string         `json:"topic"`
	Partition       *int32         `json:"partition"` // nil: chosen by the producer (no key)
	TimestampMs     int64          `json:"timestamp_ms"`
	SendOffsetMs    float64        `json:"send_offset_ms"` // after the start of the replay
	Key             []byte         `json:"key"`
	Value           []byte         `json:"value"`
	Headers         []store.Header `json:"headers"`
}

// DryRun is the result of a dry run.
type DryRun struct {
	Source    Source          `json:"source"`
	Preflight Preflight       `json:"preflight"`
	Messages  []DryRunMessage `json:"messages"`
	// LoopDurationMs is the wall time of one loop (0 at max speed).
	LoopDurationMs int64 `json:"loop_duration_ms"`
}

// ---------------------------------------------------------------- run

// Producer is the part of *kgo.Client the player uses (faked in tests).
type Producer interface {
	Produce(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error))
	Flush(ctx context.Context) error
	Close()
}

// ProducerFactory creates a producer for a connection.
type ProducerFactory func(conn store.Connection, opts ...kgo.Opt) (Producer, error)

// KafkaProducer is the ProducerFactory used outside tests.
func KafkaProducer(conn store.Connection, opts ...kgo.Opt) (Producer, error) {
	return kafkax.NewClient(conn, opts...)
}

// PlaySample is the per-second progress report of a replay.
type PlaySample struct {
	ElapsedMs int64   `json:"elapsed_ms"`
	Sent      int64   `json:"sent"`  // handed to the producer
	Acked     int64   `json:"acked"` // confirmed by the brokers
	Errors    int64   `json:"errors"`
	Bytes     int64   `json:"bytes"` // acked payload bytes
	Rate      float64 `json:"rate"`  // acked messages/s over the last interval
	ByteRate  float64 `json:"byte_rate"`
	// Ack latency over the last interval.
	Latency stats.Latency `json:"latency"`
	Loop    int           `json:"loop"`  // current loop, 1-based
	Loops   int           `json:"loops"` // 0 = until stopped
	// LoopSent is how many messages of the current loop were sent.
	LoopSent  int64 `json:"loop_sent"`
	LoopTotal int64 `json:"loop_total"`
	// BehindMs is how late the last send was against the schedule (0 at
	// max speed): a growing value means the target cannot keep up.
	BehindMs int64 `json:"behind_ms"`
	// WaitMs is how long until the next send when waiting for a gap.
	WaitMs int64            `json:"wait_ms"`
	Topics map[string]int64 `json:"topics"` // acked per target topic
}

// PlaySummary is the final report of a replay.
type PlaySummary struct {
	Source         Source           `json:"source"`
	Target         string           `json:"target"`
	Sent           int64            `json:"sent"`
	Acked          int64            `json:"acked"`
	Errors         int64            `json:"errors"`
	Bytes          int64            `json:"bytes"`
	LoopsCompleted int              `json:"loops_completed"`
	StoppedBy      string           `json:"stopped_by"` // end | user | cancelled | error
	DurationMs     int64            `json:"duration_ms"`
	Latency        stats.Latency    `json:"latency"`
	MaxBehindMs    int64            `json:"max_behind_ms"`
	Topics         map[string]int64 `json:"topics"`
	FirstError     string           `json:"first_error,omitempty"`
}

// Player replays tapes and mixtapes into a Kafka cluster.
type Player struct {
	Store       store.Store
	Log         *slog.Logger
	Now         func() time.Time
	Targets     TargetLookup    // default KafkaTargets
	NewProducer ProducerFactory // default KafkaProducer
	PageSize    int             // messages buffered per stream; 0 = automatic
	// SampleEvery is the progress interval (default 1s).
	SampleEvery time.Duration
}

func (pl *Player) defaults() {
	if pl.Now == nil {
		pl.Now = time.Now
	}
	if pl.Log == nil {
		pl.Log = slog.Default()
	}
	if pl.Targets == nil {
		pl.Targets = KafkaTargets
	}
	if pl.NewProducer == nil {
		pl.NewProducer = KafkaProducer
	}
	if pl.SampleEvery <= 0 {
		pl.SampleEvery = time.Second
	}
}

// Prepare validates the parameters, loads the source and runs the preflight.
// The returned error is set when the replay cannot start.
func (pl *Player) Prepare(ctx context.Context, conn store.Connection, p *PlayParams) (Source, Preflight, error) {
	pl.defaults()
	if err := p.Validate(); err != nil {
		return Source{}, Preflight{}, err
	}
	if err := CheckTarget(conn); err != nil {
		return Source{}, Preflight{}, err
	}
	src, err := LoadSource(ctx, pl.Store, p.Source)
	if err != nil {
		return src, Preflight{}, err
	}
	if src.Count == 0 {
		return src, Preflight{}, &store.ValidationError{Field: "source", Message: "the source has no messages"}
	}
	pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	pf, err := RunPreflight(pctx, pl.Targets, conn, &src, p)
	if err != nil {
		return src, pf, err
	}
	sch := Schedule{Speed: p.Speed, SpanMs: src.SpanMs(), GapMs: p.LoopGapMs, Mode: p.Timestamps}
	loops := p.Loops
	if p.LoopForever {
		loops = 2
	}
	if lead := sch.MaxLeadMs(loops); lead > 3600*1000 {
		pf.Warnings = append(pf.Warnings, fmt.Sprintf(
			"shifted timestamps run up to %s ahead of the clock; brokers reject records stamped more than "+
				"log.message.timestamp.after.max.ms in the future (1 hour by default since Kafka 4.0): consider send_time",
			(time.Duration(lead)*time.Millisecond).Round(time.Second)))
	}
	return src, pf, nil
}

// DryRun returns the first n records exactly as Run would send them.
func (pl *Player) DryRun(ctx context.Context, conn store.Connection, p PlayParams, n int) (DryRun, error) {
	src, pf, err := pl.Prepare(ctx, conn, &p)
	dr := DryRun{Source: src, Preflight: pf, Messages: []DryRunMessage{}}
	if err != nil {
		return dr, err
	}
	if n <= 0 || n > 1000 {
		n = 20
	}
	start := pl.Now()
	sch := Schedule{Start: start, Speed: p.Speed, Ts0Ms: src.TsMinMs, SpanMs: src.SpanMs(), GapMs: p.LoopGapMs, Mode: p.Timestamps}
	dr.LoopDurationMs = sch.LoopDuration().Milliseconds()
	part := kgo.StickyKeyPartitioner(nil)
	partCount := map[string]int{}
	for _, t := range pf.Topics {
		partCount[t.Target] = t.TargetPartitions
	}
	for loop := 0; len(dr.Messages) < n && (p.LoopForever || loop < p.Loops); loop++ {
		mg := NewMerger(pl.Store.Mixtapes(), &src, min(n, 1000))
		for len(dr.Messages) < n {
			m, ok, err := mg.Next(ctx)
			if err != nil {
				return dr, err
			}
			if !ok {
				break
			}
			at := sch.SendAt(loop, m.TimestampMs)
			d := DryRunMessage{
				Loop: loop + 1, TapeID: m.TapeID, Seq: m.Seq, SourceTopic: m.Topic, SourcePartition: m.Partition,
				Topic: p.Target(m.Topic), TimestampMs: sch.Timestamp(loop, m.TimestampMs, at),
				SendOffsetMs: float64(at.Sub(start).Microseconds()) / 1000,
				Key:          m.Key, Value: m.Value, Headers: m.Headers,
			}
			switch {
			case p.Partitioning == PartKeep:
				pp := m.Partition
				d.Partition = &pp
			case m.Key != nil && partCount[d.Topic] > 0:
				pp := int32(part.ForTopic(d.Topic).Partition(&kgo.Record{Key: m.Key}, partCount[d.Topic]))
				d.Partition = &pp
			}
			dr.Messages = append(dr.Messages, d)
		}
	}
	return dr, nil
}

// playCounters are updated by producer callbacks and read by the sampler.
type playCounters struct {
	sent, acked, errors, bytes atomic.Int64
	loop, loopSent             atomic.Int64
	behindMs, maxBehindMs      atomic.Int64
	nextSendUnixNano           atomic.Int64 // 0 = not waiting
	topics                     map[string]*atomic.Int64
	lat                        stats.Histogram
}

// Run replays the source described by p into conn.
func (pl *Player) Run(ctx context.Context, conn store.Connection, p PlayParams, ctl Controller) (PlaySummary, error) {
	pl.defaults()
	started := pl.Now()
	sum := PlaySummary{Target: conn.Name, Topics: map[string]int64{}}
	src, pf, err := pl.Prepare(ctx, conn, &p)
	sum.Source = src
	if err != nil {
		return sum, err
	}
	if err := pf.Err(); err != nil {
		return sum, err
	}
	for _, w := range pf.Warnings {
		ctl.Logf("warn", "%s", w)
	}

	codec, _ := compressionCodec(p.Compression)
	opts := []kgo.Opt{
		kgo.ProducerBatchCompression(codec),
		// No RecordDeliveryTimeout: franz-go measures it from the record
		// timestamp, so replays with original (old) timestamps would fail at
		// once. Bounded retries surface a dead cluster instead.
		kgo.RecordRetries(30),
		kgo.MaxBufferedRecords(20_000),
	}
	if p.Partitioning == PartKeep {
		opts = append(opts, kgo.RecordPartitioner(kgo.ManualPartitioner()))
	} else {
		opts = append(opts, kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)))
	}
	if !p.MaxSpeed {
		opts = append(opts, kgo.ProducerLinger(0)) // send on schedule, not in 10 ms batches
	}
	prod, err := pl.NewProducer(conn, opts...)
	if err != nil {
		return sum, &kafkaErr{err}
	}
	closed := false
	defer func() {
		if !closed {
			prod.Close()
		}
	}()

	c := &playCounters{topics: map[string]*atomic.Int64{}}
	for _, t := range pf.Topics {
		if c.topics[t.Target] == nil {
			c.topics[t.Target] = new(atomic.Int64)
		}
	}
	var (
		firstErr     atomic.Pointer[error]
		failed       = make(chan struct{})
		failOnce     sync.Once
		totalLat     stats.Snapshot
		totalLatMu   sync.Mutex
		loopsLabel   = p.Loops
		loopTotal    = src.Count
		lastSample   = started
		lastAcked    int64
		lastBytes    int64
		sampleMu     sync.Mutex
		sampleTopics = func() map[string]int64 {
			out := make(map[string]int64, len(c.topics))
			for k, v := range c.topics {
				out[k] = v.Load()
			}
			return out
		}
	)
	takeSample := func(now time.Time) {
		sampleMu.Lock()
		defer sampleMu.Unlock()
		snap := c.lat.Take(true)
		totalLatMu.Lock()
		totalLat.Merge(snap)
		totalLatMu.Unlock()
		dt := now.Sub(lastSample).Seconds()
		if dt <= 0 {
			dt = 1
		}
		acked, bytes := c.acked.Load(), c.bytes.Load()
		var wait int64
		if ns := c.nextSendUnixNano.Load(); ns > 0 {
			wait = max(0, time.Unix(0, ns).Sub(now).Milliseconds())
		}
		ctl.Sample(now, PlaySample{
			ElapsedMs: now.Sub(started).Milliseconds(), Sent: c.sent.Load(), Acked: acked, Errors: c.errors.Load(),
			Bytes: bytes, Rate: float64(acked-lastAcked) / dt, ByteRate: float64(bytes-lastBytes) / dt,
			Latency: snap.Latency(), Loop: int(c.loop.Load()), Loops: loopsLabel,
			LoopSent: c.loopSent.Load(), LoopTotal: loopTotal, BehindMs: c.behindMs.Load(), WaitMs: wait,
			Topics: sampleTopics(),
		})
		lastSample, lastAcked, lastBytes = now, acked, bytes
	}
	samplerDone := make(chan struct{})
	samplerStop := make(chan struct{})
	go func() {
		defer close(samplerDone)
		t := time.NewTicker(pl.SampleEvery)
		defer t.Stop()
		for {
			select {
			case <-samplerStop:
				return
			case <-t.C:
				takeSample(pl.Now())
			}
		}
	}()

	topicNames := make([]string, 0, len(pf.Topics))
	for _, t := range pf.Topics {
		if t.Source == t.Target {
			topicNames = append(topicNames, t.Source)
		} else {
			topicNames = append(topicNames, t.Source+" → "+t.Target)
		}
	}
	speed := "max speed"
	if !p.MaxSpeed {
		speed = fmt.Sprintf("%g×", p.Speed)
	}
	loops := "once"
	switch {
	case p.LoopForever:
		loops = "until stopped"
	case p.Loops > 1:
		loops = fmt.Sprintf("%d times", p.Loops)
	}
	ctl.Logf("info", "playing %s %q (%d messages) to %s at %s, %s: %s",
		src.Kind, src.Name, src.Count, conn.Name, speed, loops, strings.Join(topicNames, ", "))

	sch := Schedule{Start: started, Speed: p.Speed, Ts0Ms: src.TsMinMs, SpanMs: src.SpanMs(), GapMs: p.LoopGapMs, Mode: p.Timestamps}
	stoppedBy := ""
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()

	// wait blocks until t; it returns a stop reason when interrupted.
	wait := func(t time.Time) string {
		d := t.Sub(pl.Now())
		if d < time.Millisecond {
			return ""
		}
		c.nextSendUnixNano.Store(t.UnixNano())
		defer c.nextSendUnixNano.Store(0)
		timer.Reset(d)
		select {
		case <-timer.C:
			return ""
		case <-ctl.Stopping():
		case <-ctx.Done():
			timer.Stop()
			return "cancelled"
		case <-failed:
			timer.Stop()
			return "error"
		}
		timer.Stop() // Go 1.23+: no stale tick can be received after Stop
		return "user"
	}
	check := func() string {
		select {
		case <-ctx.Done():
			return "cancelled"
		case <-failed:
			return "error"
		case <-ctl.Stopping():
			return "user"
		default:
			return ""
		}
	}

	loopsDone := 0
loops:
	for loop := 0; p.LoopForever || loop < p.Loops; loop++ {
		c.loop.Store(int64(loop + 1))
		c.loopSent.Store(0)
		if loop > 0 {
			ctl.Logf("info", "loop %d", loop+1)
		}
		mg := NewMerger(pl.Store.Mixtapes(), &src, pl.PageSize)
		for n := 0; ; n++ {
			if n%256 == 0 { // the select is cheap, but not free at 100k+ msg/s
				if stoppedBy = check(); stoppedBy != "" {
					break loops
				}
			}
			m, ok, err := mg.Next(ctx)
			if err != nil {
				if ctx.Err() != nil {
					stoppedBy = "cancelled"
					break loops
				}
				stoppedBy = "error"
				e := fmt.Errorf("read source: %w", err)
				firstErr.CompareAndSwap(nil, &e)
				break loops
			}
			if !ok {
				break
			}
			at := sch.SendAt(loop, m.TimestampMs)
			if p.Speed > 0 {
				if stoppedBy = wait(at); stoppedBy != "" {
					break loops
				}
				behind := max(0, pl.Now().Sub(at).Milliseconds())
				c.behindMs.Store(behind)
				if behind > c.maxBehindMs.Load() {
					c.maxBehindMs.Store(behind)
				}
			}
			sendAt := pl.Now()
			rec := &kgo.Record{
				Topic: p.Target(m.Topic), Key: m.Key, Value: m.Value,
				Timestamp: time.UnixMilli(sch.Timestamp(loop, m.TimestampMs, sendAt)),
			}
			if p.Partitioning == PartKeep {
				rec.Partition = m.Partition
			}
			if len(m.Headers) > 0 {
				rec.Headers = make([]kgo.RecordHeader, len(m.Headers))
				for i, h := range m.Headers {
					rec.Headers[i] = kgo.RecordHeader{Key: h.Key, Value: h.Value}
				}
			}
			size := m.Size()
			topicCount := c.topics[rec.Topic]
			c.sent.Add(1)
			c.loopSent.Add(1)
			prod.Produce(ctx, rec, func(_ *kgo.Record, err error) {
				if err != nil {
					c.errors.Add(1)
					if ctx.Err() == nil {
						e := kafkax.FriendlyError(fmt.Errorf("produce to %s: %w", rec.Topic, err))
						if firstErr.CompareAndSwap(nil, &e) {
							failOnce.Do(func() { close(failed) })
						}
					}
					return
				}
				c.lat.Record(time.Since(sendAt))
				c.acked.Add(1)
				c.bytes.Add(size)
				if topicCount != nil {
					topicCount.Add(1)
				}
			})
		}
		loopsDone++
	}
	if stoppedBy == "" {
		stoppedBy = "end"
	}

	// Wait for in-flight records unless the job was cancelled.
	if stoppedBy != "cancelled" {
		fctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		if err := prod.Flush(fctx); err != nil && ctx.Err() == nil && stoppedBy != "error" {
			e := fmt.Errorf("flush: %w", err)
			firstErr.CompareAndSwap(nil, &e)
			stoppedBy = "error"
		}
		cancel()
	}
	if stoppedBy == "end" && firstErr.Load() != nil {
		stoppedBy = "error" // an ack failed after the last send
	}
	prod.Close()
	closed = true
	close(samplerStop)
	<-samplerDone
	takeSample(pl.Now())

	totalLatMu.Lock()
	sum.Latency = totalLat.Latency()
	totalLatMu.Unlock()
	sum.Sent, sum.Acked, sum.Errors, sum.Bytes = c.sent.Load(), c.acked.Load(), c.errors.Load(), c.bytes.Load()
	sum.LoopsCompleted = loopsDone
	sum.StoppedBy = stoppedBy
	sum.DurationMs = pl.Now().Sub(started).Milliseconds()
	sum.MaxBehindMs = c.maxBehindMs.Load()
	sum.Topics = sampleTopics()
	var runErr error
	if e := firstErr.Load(); e != nil {
		runErr = *e
		sum.FirstError = runErr.Error()
	}
	ctl.Logf("info", "replay finished (%s): %d sent, %d acked, %d errors", stoppedBy, sum.Sent, sum.Acked, sum.Errors)
	switch stoppedBy {
	case "cancelled":
		return sum, context.Cause(ctx)
	case "error":
		if runErr == nil {
			runErr = errors.New("replay failed")
		}
		return sum, runErr
	}
	return sum, nil
}
