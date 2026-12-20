package parquetio

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"kassette/internal/store"
)

func sampleMessages(n int) []store.Message {
	var out []store.Message
	for i := 0; i < n; i++ {
		m := store.Message{Topic: []string{"orders", "quotes"}[i%2], Partition: int32(i % 3), Offset: int64(1000 + i),
			TimestampMs: 1_700_000_000_000 + int64(i)*7,
			Key:         []byte(fmt.Sprintf("k-%d", i)), Value: []byte(fmt.Sprintf(`{"i":%d}`, i))}
		switch i % 10 {
		case 1:
			m.Key = nil // null key
		case 2:
			m.Key = []byte{} // empty key
		case 3:
			m.Value = nil // tombstone
		case 4:
			m.Value = []byte{}
		case 5:
			m.Value = []byte{0, 0xff, 0xfe, 0, 'x', 0x80} // not UTF-8
		case 6:
			m.Headers = []store.Header{{Key: "trace", Value: []byte{1, 2, 0}}, {Key: "null", Value: nil}, {Key: "empty", Value: []byte{}}, {Key: "trace", Value: []byte("dup key")}}
		}
		out = append(out, m)
	}
	return out
}

func TestRoundTrip(t *testing.T) {
	msgs := sampleMessages(120_003) // > two row groups
	var buf bytes.Buffer
	exported := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	info := Info{Kind: "tape", Name: "smoke ✓", Description: "d", Tags: []string{"a", "b"}, Source: "staging",
		Topics: []store.TapeTopic{{Topic: "orders", Partitions: 3}, {Topic: "quotes", Partitions: 3}},
		Count:  int64(len(msgs)), ExportedAt: exported, Version: "1.2.3"}
	w := NewWriter(&buf, info)
	for i := 0; i < len(msgs); i += 7000 {
		if err := w.Write(msgs[i:min(i+7000, len(msgs))]); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	f, err := Open(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if f.Rows != int64(len(msgs)) {
		t.Fatalf("rows %d", f.Rows)
	}
	got := f.Info
	if got.Kind != "tape" || got.Name != "smoke ✓" || got.Source != "staging" || got.Format != FormatVersion ||
		!reflect.DeepEqual(got.Tags, info.Tags) || len(got.Topics) != 2 || got.Topics[1].Partitions != 3 ||
		got.Count != int64(len(msgs)) || !got.ExportedAt.Equal(exported) || got.Version != "1.2.3" {
		t.Fatalf("info: %+v", got)
	}

	var all []store.Message
	if err := f.Read(997, func(b []store.Message) error { all = append(all, b...); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(all) != len(msgs) {
		t.Fatalf("read %d of %d", len(all), len(msgs))
	}
	// Compared after reading everything: catches buffers reused across batches.
	for i, w := range msgs {
		g := all[i]
		if g.Topic != w.Topic || g.Partition != w.Partition || g.Offset != w.Offset || g.TimestampMs != w.TimestampMs {
			t.Fatalf("%d: %+v != %+v", i, g, w)
		}
		if !bytes.Equal(g.Key, w.Key) || (g.Key == nil) != (w.Key == nil) {
			t.Fatalf("%d: key %v (nil %v), want %v (nil %v)", i, g.Key, g.Key == nil, w.Key, w.Key == nil)
		}
		if !bytes.Equal(g.Value, w.Value) || (g.Value == nil) != (w.Value == nil) {
			t.Fatalf("%d: value %v (nil %v), want %v (nil %v)", i, g.Value, g.Value == nil, w.Value, w.Value == nil)
		}
		if len(g.Headers) != len(w.Headers) {
			t.Fatalf("%d: headers %v", i, g.Headers)
		}
		for j := range w.Headers {
			if g.Headers[j].Key != w.Headers[j].Key || !bytes.Equal(g.Headers[j].Value, w.Headers[j].Value) ||
				(g.Headers[j].Value == nil) != (w.Headers[j].Value == nil) {
				t.Fatalf("%d header %d: %+v want %+v", i, j, g.Headers[j], w.Headers[j])
			}
		}
	}
}

func TestOpenRejectsOtherFiles(t *testing.T) {
	if _, err := Open(bytes.NewReader([]byte("not parquet at all")), 18); !errors.Is(err, ErrFormat) {
		t.Fatalf("garbage: %v", err)
	}
	type other struct {
		Topic string `parquet:"topic"`
		Body  []byte `parquet:"body"`
	}
	var buf bytes.Buffer
	if err := parquet.Write(&buf, []other{{"a", []byte("x")}}); err != nil {
		t.Fatal(err)
	}
	_, err := Open(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if !errors.Is(err, ErrFormat) || !bytes.Contains([]byte(err.Error()), []byte("partition, timestamp, key, value")) {
		t.Fatalf("missing columns: %v", err)
	}

	// A file from another tool with the right columns (no metadata, no
	// headers, offset or seq) is accepted.
	type foreign struct {
		Topic     string    `parquet:"topic"`
		Partition int32     `parquet:"partition"`
		Timestamp time.Time `parquet:"timestamp,timestamp(microsecond)"`
		Key       []byte    `parquet:"key,optional"`
		Value     []byte    `parquet:"value,optional"`
	}
	buf.Reset()
	if err := parquet.Write(&buf, []foreign{{"t", 2, time.UnixMilli(5000), nil, []byte("v")}}); err != nil {
		t.Fatal(err)
	}
	f, err := Open(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil || f.Info.Format != 0 || f.Rows != 1 {
		t.Fatalf("foreign: %v %+v", err, f)
	}
	var got []store.Message
	_ = f.Read(10, func(b []store.Message) error { got = append(got, b...); return nil })
	if len(got) != 1 || got[0].Partition != 2 || got[0].TimestampMs != 5000 || got[0].Key != nil || string(got[0].Value) != "v" {
		t.Fatalf("foreign row: %+v", got)
	}
}
