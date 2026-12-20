// Package parquetio writes tapes and mixtapes to Parquet files and reads
// them back. The format is one row per Kafka record, readable with DuckDB:
//
//	SELECT topic, partition, timestamp, CAST(value AS VARCHAR) FROM 'tape.parquet';
//
// Keys, values and header values are raw bytes; null and empty are distinct.
// Tape details (name, tags, topics...) are stored in the file's key/value
// metadata under "kassette.*" keys.
package parquetio

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress/zstd"

	"kassette/internal/store"
)

// FormatVersion is written to "kassette.format"; readers accept files
// without it (written by other tools) as long as the columns match.
const FormatVersion = 1

// Metadata keys.
const (
	MetaFormat      = "kassette.format"
	MetaKind        = "kassette.kind" // tape | mixtape
	MetaName        = "kassette.name"
	MetaDescription = "kassette.description"
	MetaTags        = "kassette.tags"   // JSON array
	MetaSource      = "kassette.source" // source connection name
	MetaTopics      = "kassette.topics" // JSON [{topic, partitions}]
	MetaCount       = "kassette.count"
	MetaExportedAt  = "kassette.exported_at" // RFC 3339
	MetaVersion     = "kassette.version"     // app version
)

// Header is one record header.
type Header struct {
	Key   string `parquet:"key"`
	Value []byte `parquet:"value,optional"`
}

// Row is one Kafka record.
type Row struct {
	Seq       int64     `parquet:"seq"`
	Topic     string    `parquet:"topic,dict"`
	Partition int32     `parquet:"partition"`
	Offset    int64     `parquet:"offset"`
	Timestamp time.Time `parquet:"timestamp,timestamp(millisecond)"`
	Key       []byte    `parquet:"key,optional"`
	Value     []byte    `parquet:"value,optional"`
	Headers   []Header  `parquet:"headers,list"`
}

// Info describes the exported tape or mixtape.
type Info struct {
	Kind        string            `json:"kind"`
	Name        string            `json:"name"`
	Description string            `json:"description,omitempty"`
	Tags        []string          `json:"tags,omitempty"`
	Source      string            `json:"source,omitempty"`
	Topics      []store.TapeTopic `json:"topics,omitempty"`
	Count       int64             `json:"count"`
	ExportedAt  time.Time         `json:"exported_at,omitzero"`
	Version     string            `json:"version,omitempty"`
	Format      int               `json:"format,omitempty"` // 0 = not written by Kassette
}

// Writer writes messages to a Parquet stream.
type Writer struct {
	w    *parquet.GenericWriter[Row]
	rows []Row
	n    int64
}

// NewWriter starts a file. Info.Count is written as given (it is the
// expected row count; readers use the real count from the footer).
func NewWriter(out io.Writer, info Info) *Writer {
	tags, _ := json.Marshal(info.Tags)
	type topicMeta struct {
		Topic      string `json:"topic"`
		Partitions int    `json:"partitions"`
	}
	tm := make([]topicMeta, 0, len(info.Topics))
	for _, t := range info.Topics {
		tm = append(tm, topicMeta{t.Topic, t.Partitions})
	}
	topics, _ := json.Marshal(tm)
	if info.ExportedAt.IsZero() {
		info.ExportedAt = time.Now()
	}
	opts := []parquet.WriterOption{
		parquet.Compression(&zstd.Codec{Level: zstd.SpeedDefault}),
		parquet.MaxRowsPerRowGroup(50_000),
		parquet.CreatedBy("kassette", info.Version, ""),
		parquet.KeyValueMetadata(MetaFormat, strconv.Itoa(FormatVersion)),
		parquet.KeyValueMetadata(MetaKind, info.Kind),
		parquet.KeyValueMetadata(MetaName, info.Name),
		parquet.KeyValueMetadata(MetaDescription, info.Description),
		parquet.KeyValueMetadata(MetaTags, string(tags)),
		parquet.KeyValueMetadata(MetaSource, info.Source),
		parquet.KeyValueMetadata(MetaTopics, string(topics)),
		parquet.KeyValueMetadata(MetaCount, strconv.FormatInt(info.Count, 10)),
		parquet.KeyValueMetadata(MetaExportedAt, info.ExportedAt.UTC().Format(time.RFC3339)),
		parquet.KeyValueMetadata(MetaVersion, info.Version),
	}
	return &Writer{w: parquet.NewGenericWriter[Row](out, opts...)}
}

// Write appends messages. Seq is renumbered from 0 in write order, so an
// exported mixtape keeps its play order.
func (w *Writer) Write(msgs []store.Message) error {
	w.rows = w.rows[:0]
	for i := range msgs {
		m := &msgs[i]
		r := Row{Seq: w.n, Topic: m.Topic, Partition: m.Partition, Offset: m.Offset,
			Timestamp: time.UnixMilli(m.TimestampMs).UTC(), Key: m.Key, Value: m.Value}
		if len(m.Headers) > 0 {
			r.Headers = make([]Header, len(m.Headers))
			for j, h := range m.Headers {
				r.Headers[j] = Header{Key: h.Key, Value: h.Value}
			}
		}
		w.rows = append(w.rows, r)
		w.n++
	}
	_, err := w.w.Write(w.rows)
	return err
}

// Rows is the number of rows written so far.
func (w *Writer) Rows() int64 { return w.n }

// Close writes the footer. The underlying writer is not closed.
func (w *Writer) Close() error { return w.w.Close() }

// ---------------------------------------------------------------- reading

// required columns and their accepted physical types.
var requiredColumns = []string{"topic", "partition", "timestamp", "key", "value"}

// File is an open Parquet file of Kafka records.
type File struct {
	f    *parquet.File
	Info Info
	Rows int64
}

// ErrFormat marks files that are not usable as a tape.
var ErrFormat = errors.New("not a Kassette tape file")

// Open reads the footer and checks the columns.
func Open(r io.ReaderAt, size int64) (*File, error) {
	f, err := parquet.OpenFile(r, size)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrFormat, err)
	}
	fields := map[string]bool{}
	for _, fl := range f.Schema().Fields() {
		fields[fl.Name()] = true
	}
	var missing []string
	for _, c := range requiredColumns {
		if !fields[c] {
			missing = append(missing, c)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("%w: missing column(s) %s (need %s)", ErrFormat,
			strings.Join(missing, ", "), strings.Join(requiredColumns, ", "))
	}
	out := &File{f: f, Rows: f.NumRows()}
	meta := func(k string) string { v, _ := f.Lookup(k); return v }
	out.Info = Info{Kind: meta(MetaKind), Name: meta(MetaName), Description: meta(MetaDescription),
		Source: meta(MetaSource), Version: meta(MetaVersion)}
	out.Info.Format, _ = strconv.Atoi(meta(MetaFormat))
	if out.Info.Format > FormatVersion {
		return nil, fmt.Errorf("%w: written by a newer Kassette (format %d, this version reads %d)", ErrFormat, out.Info.Format, FormatVersion)
	}
	_ = json.Unmarshal([]byte(meta(MetaTags)), &out.Info.Tags)
	_ = json.Unmarshal([]byte(meta(MetaTopics)), &out.Info.Topics)
	out.Info.Count, _ = strconv.ParseInt(meta(MetaCount), 10, 64)
	out.Info.ExportedAt, _ = time.Parse(time.RFC3339, meta(MetaExportedAt))
	return out, nil
}

// Read calls fn with batches of up to batch messages, in file order.
// Messages handed to fn are not reused.
func (f *File) Read(batch int, fn func([]store.Message) error) error {
	if batch <= 0 {
		batch = 5000
	}
	r := parquet.NewGenericReader[Row](f.f)
	defer r.Close()
	rows := make([]Row, batch)
	for {
		n, err := r.Read(rows)
		if n > 0 {
			msgs := make([]store.Message, n)
			for i := range rows[:n] {
				row := &rows[i]
				m := store.Message{Topic: row.Topic, Partition: row.Partition, Offset: row.Offset,
					TimestampMs: row.Timestamp.UnixMilli(), Key: row.Key, Value: row.Value}
				if len(row.Headers) > 0 {
					m.Headers = make([]store.Header, len(row.Headers))
					for j, h := range row.Headers {
						m.Headers[j] = store.Header{Key: h.Key, Value: h.Value}
					}
				}
				msgs[i] = m
				*row = Row{} // drop references: the next Read reuses the slice
			}
			if ferr := fn(msgs); ferr != nil {
				return ferr
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read parquet: %w", err)
		}
	}
}
