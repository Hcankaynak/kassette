package engine

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"kassette/internal/parquetio"
	"kassette/internal/store"
)

func importBytes(t *testing.T, s store.Store, b []byte, p ImportParams) (ImportSummary, error) {
	t.Helper()
	f, err := OpenImport(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	return (&Transfer{Store: s}).Import(context.Background(), f, p, newPlayCtl())
}

func TestExportImportTape(t *testing.T) {
	src := playStore(t)
	msgs := threeTopics()
	msgs[1].Key = nil
	msgs[2].Value = nil
	msgs[3].Value = []byte{}
	msgs[4].Headers = []store.Header{{Key: "h", Value: []byte{0, 0xff}}, {Key: "n"}}
	tp := seedTape(t, src, "three", msgs)
	_, _ = src.Tapes().Update(context.Background(), tp.ID, store.TapeUpdate{Description: ptr("desc"), Tags: &[]string{"x", "y"}})

	var buf bytes.Buffer
	ctl := newPlayCtl()
	sum, err := (&Transfer{Store: src, Version: "test"}).Export(context.Background(), SourceRef{TapeID: tp.ID}, &buf, ctl)
	if err != nil {
		t.Fatal(err)
	}
	if sum.Rows != 7 || sum.FileBytes != int64(buf.Len()) || sum.Kind != "tape" {
		t.Fatalf("export summary %+v", sum)
	}

	dst := playStore(t)
	isum, err := importBytes(t, dst, buf.Bytes(), ImportParams{FileName: "three.parquet"})
	if err != nil || isum.Rows != 7 || isum.StoppedBy != "end" || isum.Topics["orders"] != 3 {
		t.Fatalf("import: %v %+v", err, isum)
	}
	got, _ := dst.Tapes().Get(context.Background(), isum.TapeID)
	if got.Name != "three" || got.Kind != store.KindImported || got.Status != store.TapeComplete || got.Description != "desc" ||
		strings.Join(got.Tags, ",") != "x,y" || got.RecordCount != 7 || got.SizeBytes != tp.SizeBytes ||
		got.TsMinMs != tp.TsMinMs || got.TsMaxMs != tp.TsMaxMs {
		t.Fatalf("imported tape: %+v", got)
	}
	if len(got.Topics) != 3 || got.Topics[0].Topic != "orders" || got.Topics[0].Partitions != 2 {
		t.Fatalf("topics: %+v", got.Topics)
	}
	a, _ := src.Tapes().Messages(context.Background(), tp.ID, store.MessageQuery{AfterSeq: -1, Limit: 100})
	b, _ := dst.Tapes().Messages(context.Background(), isum.TapeID, store.MessageQuery{AfterSeq: -1, Limit: 100})
	for i := range a {
		x, y := a[i], b[i]
		if x.Topic != y.Topic || x.Partition != y.Partition || x.Offset != y.Offset || x.TimestampMs != y.TimestampMs ||
			!bytes.Equal(x.Key, y.Key) || (x.Key == nil) != (y.Key == nil) ||
			!bytes.Equal(x.Value, y.Value) || (x.Value == nil) != (y.Value == nil) || len(x.Headers) != len(y.Headers) {
			t.Fatalf("message %d differs:\n%+v\n%+v", i, x, y)
		}
	}
	if b[4].Headers[1].Value != nil || !bytes.Equal(b[4].Headers[0].Value, []byte{0, 0xff}) {
		t.Fatalf("headers: %+v", b[4].Headers)
	}

	// Name override.
	isum, _ = importBytes(t, dst, buf.Bytes(), ImportParams{Name: "renamed"})
	if isum.TapeName != "renamed" {
		t.Fatalf("override: %+v", isum)
	}
}

func ptr[T any](v T) *T { return &v }

func TestExportMixtapeInPlayOrder(t *testing.T) {
	s := playStore(t)
	tp := seedTape(t, s, "three", threeTopics())
	mx, err := s.Mixtapes().Create(context.Background(), store.Mixtape{Name: "mix", Parts: []store.MixtapePart{
		{TapeID: tp.ID, Filter: store.MessageFilter{Topics: []string{"orders", "trades"}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	sum, err := (&Transfer{Store: s}).Export(context.Background(), SourceRef{MixtapeID: mx.ID}, &buf, newPlayCtl())
	if err != nil || sum.Rows != 5 || sum.Kind != "mixtape" || sum.Name != "mix" {
		t.Fatalf("export: %v %+v", err, sum)
	}
	f, _ := parquetio.Open(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	var keys []string
	_ = f.Read(2, func(b []store.Message) error {
		for _, m := range b {
			keys = append(keys, string(m.Key))
		}
		return nil
	})
	// Timestamp order: o1 1000, o3 1010, t1 1025, o2 1030, t2 1040.
	if got := strings.Join(keys, " "); got != "o1 o3 t1 o2 t2" || f.Info.Kind != "mixtape" {
		t.Fatalf("order %q kind %q", got, f.Info.Kind)
	}
}

func TestImportStopKeepsIncompleteTape(t *testing.T) {
	s := playStore(t)
	var msgs []store.Message
	for i := int64(0); i < 20_000; i++ {
		msgs = append(msgs, msg("a", int32(i%4), i, 1000+i, "k"))
	}
	src := seedTape(t, s, "big", msgs)
	var buf bytes.Buffer
	if _, err := (&Transfer{Store: s}).Export(context.Background(), SourceRef{TapeID: src.ID}, &buf, newPlayCtl()); err != nil {
		t.Fatal(err)
	}
	f, _ := OpenImport(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	ctl := newPlayCtl()
	close(ctl.stopping) // stop after the first batch
	sum, err := (&Transfer{Store: s}).Import(context.Background(), f, ImportParams{}, ctl)
	if err != nil || sum.StoppedBy != "user" || sum.Rows != 5000 {
		t.Fatalf("stopped import: %v %+v", err, sum)
	}
	tp, _ := s.Tapes().Get(context.Background(), sum.TapeID)
	if tp.Status != store.TapeIncomplete || tp.RecordCount != 5000 {
		t.Fatalf("tape: %+v", tp)
	}

	// Exports refuse tapes still being written.
	busy, _ := s.Tapes().Create(context.Background(), store.Tape{Name: "busy"})
	if _, err := (&Transfer{Store: s}).Export(context.Background(), SourceRef{TapeID: busy.ID}, &bytes.Buffer{}, newPlayCtl()); err == nil {
		t.Fatal("export of a recording tape should fail")
	}
	if _, err := OpenImport(bytes.NewReader([]byte("nope")), 4); err == nil {
		t.Fatal("garbage import should fail")
	}
}
