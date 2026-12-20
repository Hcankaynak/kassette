// Package metrics exposes Prometheus metrics on /metrics: jobs, message
// rates (as counters), replay errors and storage size.
package metrics

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"kassette/internal/engine"
	"kassette/internal/store"
)

// Direction labels for message counters.
const (
	Recorded = "recorded" // consumed from Kafka into a tape
	Replayed = "replayed" // acknowledged by the target cluster
	Imported = "imported" // read from a Parquet file into a tape
	Exported = "exported" // written to a Parquet file
)

// StatsFunc reports storage usage (sqlite.DB.Stats).
type StatsFunc func(ctx context.Context) (store.StorageStats, error)

// Metrics is a jobs.Observer and the /metrics handler.
type Metrics struct {
	reg *prometheus.Registry

	running  *prometheus.GaugeVec
	started  *prometheus.CounterVec
	finished *prometheus.CounterVec
	messages *prometheus.CounterVec
	bytes    *prometheus.CounterVec
	errors   prometheus.Counter
	duration *prometheus.HistogramVec

	mu   sync.Mutex
	seen map[int64]counts // cumulative counts already added, per running job
}

type counts struct{ msgs, bytes, errors int64 }

// New registers all metrics. stats may be nil.
func New(version string, stats StatsFunc) *Metrics {
	m := &Metrics{reg: prometheus.NewRegistry(), seen: map[int64]counts{}}
	m.running = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kassette_jobs_running", Help: "Jobs running now, by type.",
	}, []string{"type"})
	m.started = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "kassette_jobs_started_total", Help: "Jobs started, by type.",
	}, []string{"type"})
	m.finished = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "kassette_jobs_finished_total", Help: "Jobs finished, by type and final status (succeeded, failed, cancelled, interrupted).",
	}, []string{"type", "status"})
	m.messages = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "kassette_messages_total", Help: "Kafka messages moved, by direction (recorded, replayed, imported, exported). rate() gives msg/s.",
	}, []string{"direction"})
	m.bytes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "kassette_message_bytes_total", Help: "Payload bytes (key + value + headers) moved, by direction; for exports, Parquet file bytes.",
	}, []string{"direction"})
	m.errors = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "kassette_replay_errors_total", Help: "Messages the target cluster did not acknowledge during replays.",
	})
	m.duration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "kassette_job_duration_seconds", Help: "Run time of finished jobs, by type.",
		Buckets: []float64{1, 5, 15, 60, 300, 900, 3600, 4 * 3600, 24 * 3600},
	}, []string{"type"})
	for _, d := range []string{Recorded, Replayed, Imported, Exported} {
		m.messages.WithLabelValues(d)
		m.bytes.WithLabelValues(d)
	}
	for _, t := range []store.JobType{store.JobRecord, store.JobPlay, store.JobPerf, store.JobExport, store.JobImport} {
		m.running.WithLabelValues(string(t))
	}
	info := prometheus.NewGauge(prometheus.GaugeOpts{Name: "kassette_build_info", Help: "Always 1; the version label is the running version.",
		ConstLabels: prometheus.Labels{"version": version}})
	info.Set(1)
	m.reg.MustRegister(m.running, m.started, m.finished, m.messages, m.bytes, m.errors, m.duration, info,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	if stats != nil {
		m.reg.MustRegister(&storageCollector{stats: stats})
	}
	return m
}

// Handler serves the Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{ErrorHandling: promhttp.ContinueOnError})
}

// Registry is exposed for tests.
func (m *Metrics) Registry() *prometheus.Registry { return m.reg }

// direction and cumulative counts of a sample or summary.
func extract(v any) (string, counts, bool) {
	switch s := v.(type) {
	case engine.RecordSample:
		return Recorded, counts{s.Records, s.Bytes, 0}, true
	case engine.RecordSummary:
		return Recorded, counts{s.Records, s.Bytes, 0}, true
	case engine.PlaySample:
		return Replayed, counts{s.Acked, s.Bytes, s.Errors}, true
	case engine.PlaySummary:
		return Replayed, counts{s.Acked, s.Bytes, s.Errors}, true
	case engine.ImportSummary:
		return Imported, counts{s.Rows, s.Bytes, 0}, true
	case engine.ExportSummary:
		return Exported, counts{s.Rows, s.FileBytes, 0}, true
	case *engine.RecordSummary:
		return extract(*s)
	case *engine.PlaySummary:
		return extract(*s)
	}
	return "", counts{}, false
}

func directionOf(t store.JobType) string {
	switch t {
	case store.JobRecord:
		return Recorded
	case store.JobPlay:
		return Replayed
	case store.JobImport:
		return Imported
	case store.JobExport:
		return Exported
	}
	return ""
}

// add publishes the growth of job's cumulative counts since the last call.
func (m *Metrics) add(jobID int64, dir string, c counts) {
	m.mu.Lock()
	prev := m.seen[jobID]
	m.seen[jobID] = counts{max(prev.msgs, c.msgs), max(prev.bytes, c.bytes), max(prev.errors, c.errors)}
	m.mu.Unlock()
	if d := c.msgs - prev.msgs; d > 0 {
		m.messages.WithLabelValues(dir).Add(float64(d))
	}
	if d := c.bytes - prev.bytes; d > 0 {
		m.bytes.WithLabelValues(dir).Add(float64(d))
	}
	if d := c.errors - prev.errors; d > 0 {
		m.errors.Add(float64(d))
	}
}

// JobStarted implements jobs.Observer.
func (m *Metrics) JobStarted(j store.Job) {
	m.running.WithLabelValues(string(j.Type)).Inc()
	m.started.WithLabelValues(string(j.Type)).Inc()
}

// JobSample implements jobs.Observer.
func (m *Metrics) JobSample(j store.Job, sample any) {
	if ts, ok := sample.(engine.TransferSample); ok {
		if dir := directionOf(j.Type); dir != "" {
			m.add(j.ID, dir, counts{ts.Rows, ts.Bytes, 0})
		}
		return
	}
	if dir, c, ok := extract(sample); ok {
		m.add(j.ID, dir, c)
	}
}

// JobFinished implements jobs.Observer.
func (m *Metrics) JobFinished(j store.Job, summary any) {
	if dir, c, ok := extract(summary); ok {
		m.add(j.ID, dir, c)
	}
	m.mu.Lock()
	delete(m.seen, j.ID)
	m.mu.Unlock()
	m.running.WithLabelValues(string(j.Type)).Dec()
	m.finished.WithLabelValues(string(j.Type), string(j.Status)).Inc()
	if j.StartedAt != nil && j.FinishedAt != nil {
		m.duration.WithLabelValues(string(j.Type)).Observe(j.FinishedAt.Sub(*j.StartedAt).Seconds())
	}
}

// storageCollector reads file sizes at scrape time.
type storageCollector struct{ stats StatsFunc }

var (
	dbBytesDesc   = prometheus.NewDesc("kassette_db_size_bytes", "Size of the SQLite database file.", nil, nil)
	walBytesDesc  = prometheus.NewDesc("kassette_db_wal_size_bytes", "Size of the SQLite write-ahead log.", nil, nil)
	diskFreeDesc  = prometheus.NewDesc("kassette_disk_free_bytes", "Free space on the data volume.", nil, nil)
	diskTotalDesc = prometheus.NewDesc("kassette_disk_total_bytes", "Size of the data volume.", nil, nil)
)

func (c *storageCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- dbBytesDesc
	ch <- walBytesDesc
	ch <- diskFreeDesc
	ch <- diskTotalDesc
}

func (c *storageCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := c.stats(ctx)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(dbBytesDesc, err)
		return
	}
	ch <- prometheus.MustNewConstMetric(dbBytesDesc, prometheus.GaugeValue, float64(s.DBBytes))
	ch <- prometheus.MustNewConstMetric(walBytesDesc, prometheus.GaugeValue, float64(s.WALBytes))
	if s.DiskTotalBytes > 0 {
		ch <- prometheus.MustNewConstMetric(diskFreeDesc, prometheus.GaugeValue, float64(s.DiskFreeBytes))
		ch <- prometheus.MustNewConstMetric(diskTotalDesc, prometheus.GaugeValue, float64(s.DiskTotalBytes))
	}
}
