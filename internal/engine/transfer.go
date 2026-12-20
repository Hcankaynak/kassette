package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strings"
	"time"

	"kassette/internal/parquetio"
	"kassette/internal/store"
)

// TransferSample is the per-second progress of an export or import.
type TransferSample struct {
	ElapsedMs int64   `json:"elapsed_ms"`
	Rows      int64   `json:"rows"`
	Total     int64   `json:"total"`
	Bytes     int64   `json:"bytes"` // file bytes written (export) or payload bytes stored (import)
	Rate      float64 `json:"rate"`  // rows/s over the last interval
}

// ExportSummary is the final report of an export.
type ExportSummary struct {
	Kind       string `json:"kind"` // tape | mixtape
	Name       string `json:"name"`
	Rows       int64  `json:"rows"`
	FileBytes  int64  `json:"file_bytes"`
	DurationMs int64  `json:"duration_ms"`
}

// ImportParams overrides details stored in the file.
type ImportParams struct {
	Name        string   `json:"name,omitempty"`
	Description string   `json:"description,omitempty"`
	Tags        []string `json:"tags,omitempty"`
	FileName    string   `json:"file_name,omitempty"` // for the default name and the log
}

// ImportSummary is the final report of an import.
type ImportSummary struct {
	TapeID     int64            `json:"tape_id"`
	TapeName   string           `json:"tape_name"`
	Rows       int64            `json:"rows"`
	Bytes      int64            `json:"bytes"`
	Topics     map[string]int64 `json:"topics"`
	StoppedBy  string           `json:"stopped_by"` // end | user | cancelled | error
	DurationMs int64            `json:"duration_ms"`
}

// Transfer exports and imports tapes as Parquet.
type Transfer struct {
	Store   store.Store
	Log     *slog.Logger
	Version string // written into exported files
	Now     func() time.Time
}

func (tr *Transfer) defaults() {
	if tr.Now == nil {
		tr.Now = time.Now
	}
	if tr.Log == nil {
		tr.Log = slog.Default()
	}
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// progress reports TransferSamples at most once a second.
type progress struct {
	ctl             Controller
	now             func() time.Time
	started, last   time.Time
	lastRows, total int64
}

func (p *progress) report(rows, bytes int64, force bool) {
	now := p.now()
	if !force && now.Sub(p.last) < time.Second {
		return
	}
	dt := now.Sub(p.last).Seconds()
	if dt <= 0 {
		dt = 1
	}
	p.ctl.Sample(now, TransferSample{ElapsedMs: now.Sub(p.started).Milliseconds(), Rows: rows, Total: p.total,
		Bytes: bytes, Rate: float64(rows-p.lastRows) / dt})
	p.last, p.lastRows = now, rows
}

// errStopped ends an export that was asked to stop: a partial file is not
// a valid file, so a stop is an abort for exports.
var errStopped = errors.New("stopped before the export finished")

// Export writes the tape or mixtape as Parquet to out. A tape is written in
// its recorded order; a mixtape in play order (timestamp merge), so
// importing it gives a tape that plays the same way.
func (tr *Transfer) Export(ctx context.Context, ref SourceRef, out io.Writer, ctl Controller) (ExportSummary, error) {
	tr.defaults()
	started := tr.Now()
	sum := ExportSummary{}
	src, err := LoadSource(ctx, tr.Store, ref)
	if err != nil {
		return sum, err
	}
	sum.Kind, sum.Name = src.Kind, src.Name
	info := parquetio.Info{Kind: src.Kind, Name: src.Name, Count: src.Count, ExportedAt: started, Version: tr.Version}
	if ref.TapeID > 0 {
		t, err := tr.Store.Tapes().Get(ctx, ref.TapeID)
		if err != nil {
			return sum, err
		}
		info.Description, info.Tags, info.Source = t.Description, t.Tags, t.SourceConnName
		for _, tt := range t.Topics {
			info.Topics = append(info.Topics, store.TapeTopic{Topic: tt.Topic, Partitions: tt.Partitions})
		}
	} else {
		m, err := tr.Store.Mixtapes().Get(ctx, ref.MixtapeID)
		if err != nil {
			return sum, err
		}
		info.Description = m.Description
		for _, st := range src.Topics {
			info.Topics = append(info.Topics, store.TapeTopic{Topic: st.Topic, Partitions: st.Partitions})
		}
	}
	ctl.Logf("info", "exporting %s %q (%d messages)", src.Kind, src.Name, src.Count)

	cw := &countingWriter{w: out}
	pw := parquetio.NewWriter(cw, info)
	pr := &progress{ctl: ctl, now: tr.Now, started: started, last: started, total: src.Count}
	check := func() error {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ctl.Stopping():
			return errStopped
		default:
			return nil
		}
	}
	write := func(batch []store.Message) error {
		if err := pw.Write(batch); err != nil {
			return fmt.Errorf("write parquet: %w", err)
		}
		pr.report(pw.Rows(), cw.n, false)
		return check()
	}

	if ref.TapeID > 0 {
		after := int64(-1)
		for {
			page, err := tr.Store.Tapes().Messages(ctx, ref.TapeID, store.MessageQuery{AfterSeq: after, Limit: 5000})
			if err != nil {
				return sum, err
			}
			if len(page) == 0 {
				break
			}
			if err := write(page); err != nil {
				return sum, err
			}
			after = page[len(page)-1].Seq
		}
	} else {
		mg := NewMerger(tr.Store.Mixtapes(), &src, 0)
		batch := make([]store.Message, 0, 5000)
		for {
			m, ok, err := mg.Next(ctx)
			if err != nil {
				return sum, err
			}
			if ok {
				batch = append(batch, m)
			}
			if len(batch) == cap(batch) || (!ok && len(batch) > 0) {
				if err := write(batch); err != nil {
					return sum, err
				}
				batch = batch[:0]
			}
			if !ok {
				break
			}
		}
	}
	if err := pw.Close(); err != nil {
		return sum, fmt.Errorf("write parquet: %w", err)
	}
	sum.Rows, sum.FileBytes = pw.Rows(), cw.n
	sum.DurationMs = tr.Now().Sub(started).Milliseconds()
	pr.report(sum.Rows, sum.FileBytes, true)
	ctl.Logf("info", "export finished: %d messages, %d bytes", sum.Rows, sum.FileBytes)
	return sum, nil
}

// OpenImport opens and checks a Parquet file before an import job starts.
func OpenImport(r io.ReaderAt, size int64) (*parquetio.File, error) {
	f, err := parquetio.Open(r, size)
	if err != nil {
		return nil, &store.ValidationError{Field: "file", Message: err.Error()}
	}
	return f, nil
}

// Import creates a tape from f. The tape is "importing" while rows are
// written, "complete" at the end and "incomplete" if the import stops early.
func (tr *Transfer) Import(ctx context.Context, f *parquetio.File, p ImportParams, ctl Controller) (ImportSummary, error) {
	tr.defaults()
	started := tr.Now()
	sum := ImportSummary{Topics: map[string]int64{}}
	name := strings.TrimSpace(p.Name)
	if name == "" {
		name = f.Info.Name
	}
	if name == "" {
		name = strings.TrimSuffix(p.FileName, ".parquet")
	}
	if name == "" {
		name = "imported-" + started.Format("20060102-150405")
	}
	desc := p.Description
	if desc == "" {
		desc = f.Info.Description
	}
	tags := p.Tags
	if tags == nil {
		tags = f.Info.Tags
	}
	wctx := context.WithoutCancel(ctx) // the tape must be closed even when cancelled
	tape, err := tr.Store.Tapes().Create(wctx, store.Tape{Name: name, Description: desc, Tags: tags,
		Status: store.TapeImporting, Kind: store.KindImported, SourceConnName: f.Info.Source})
	if err != nil {
		return sum, err
	}
	sum.TapeID, sum.TapeName = tape.ID, tape.Name
	ctl.SetTapeID(tape.ID)
	from := "file"
	if p.FileName != "" {
		from = fmt.Sprintf("%q", p.FileName)
	}
	ctl.Logf("info", "importing %d messages from %s into tape %q", f.Rows, from, name)

	w, err := tr.Store.Tapes().NewWriter(wctx, tape.ID, f.Info.Topics)
	if err != nil {
		return sum, err
	}
	parts := map[string]int{}
	for _, t := range f.Info.Topics {
		parts[t.Topic] = t.Partitions
	}
	pr := &progress{ctl: ctl, now: tr.Now, started: started, last: started, total: f.Rows}
	stoppedBy := "end"
	runErr := f.Read(5000, func(batch []store.Message) error {
		if err := w.Append(wctx, batch); err != nil {
			return fmt.Errorf("write tape: %w", err)
		}
		for i := range batch {
			m := &batch[i]
			sum.Rows++
			sum.Bytes += m.Size()
			sum.Topics[m.Topic]++
			if int(m.Partition)+1 > parts[m.Topic] {
				parts[m.Topic] = int(m.Partition) + 1
			}
		}
		pr.report(sum.Rows, sum.Bytes, false)
		select {
		case <-ctx.Done():
			stoppedBy = "cancelled"
			return context.Cause(ctx)
		case <-ctl.Stopping():
			stoppedBy = "user"
			return errStopped
		default:
			return nil
		}
	})
	if runErr != nil && stoppedBy == "end" {
		stoppedBy = "error"
	}

	// Record partition counts seen in the data (files from other tools
	// carry no topic list), then close the tape.
	topics := make([]store.TapeTopic, 0, len(parts))
	for t, n := range parts {
		topics = append(topics, store.TapeTopic{Topic: t, Partitions: n})
	}
	sort.Slice(topics, func(i, j int) bool { return topics[i].Topic < topics[j].Topic })
	status := store.TapeComplete
	if stoppedBy != "end" {
		status = store.TapeIncomplete
	}
	fw, err := tr.Store.Tapes().NewWriter(wctx, tape.ID, topics)
	if err == nil {
		_, err = fw.Close(wctx, status)
	} else {
		_, _ = w.Close(wctx, status)
	}
	if err != nil && runErr == nil {
		runErr = err
	}
	sum.StoppedBy = stoppedBy
	sum.DurationMs = tr.Now().Sub(started).Milliseconds()
	pr.report(sum.Rows, sum.Bytes, true)
	ctl.Logf("info", "import finished (%s): %d messages into tape %q", stoppedBy, sum.Rows, name)
	if stoppedBy == "user" {
		return sum, nil // the rows read so far are kept as an incomplete tape
	}
	return sum, runErr
}
