package api

import (
	"bytes"
	"context"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"kassette/internal/parquetio"
	"kassette/internal/store"
)

func upload(t *testing.T, h *harness, fields map[string]string, file []byte) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	for k, v := range fields {
		_ = mw.WriteField(k, v)
	}
	if file != nil {
		fw, _ := mw.CreateFormFile("file", "orders tape.parquet")
		fw.Write(file)
	}
	mw.Close()
	req := httptest.NewRequest("POST", "/api/v1/tapes/import", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	rec := httptest.NewRecorder()
	h.srv.ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec, out
}

func TestExportImportEndpoints(t *testing.T) {
	h := newHarness(t)
	h.srv.opts.TempDir = t.TempDir()
	tp := seedTape(t, h.db, "orders/tape: 1", 10)

	rec, _ := h.do("GET", "/api/v1/tapes/"+itoa(int(tp.ID))+"/export.parquet", nil)
	if rec.Code != 200 || rec.Header().Get("Content-Type") != "application/vnd.apache.parquet" ||
		!strings.Contains(rec.Header().Get("Content-Disposition"), `filename=orders_tape__1.parquet`) {
		t.Fatalf("export: %d %v", rec.Code, rec.Header())
	}
	file := rec.Body.Bytes()
	f, err := parquetio.Open(bytes.NewReader(file), int64(len(file)))
	if err != nil || f.Rows != 10 || f.Info.Name != "orders/tape: 1" {
		t.Fatalf("exported file: %v %+v", err, f)
	}
	js, _ := h.db.Jobs().List(context.Background(), store.JobFilter{Type: store.JobExport})
	if len(js) != 1 || js[0].Status != store.JobSucceeded || js[0].TapeID != tp.ID {
		t.Fatalf("export job: %+v", js)
	}
	if rec, _ = h.do("GET", "/api/v1/tapes/999/export.parquet", nil); rec.Code != 404 {
		t.Fatalf("missing tape export: %d", rec.Code)
	}

	rec, body := upload(t, h, map[string]string{"name": "copy", "tags": "a, b"}, file)
	if rec.Code != http.StatusAccepted || body["type"] != "import" {
		t.Fatalf("import: %d %s", rec.Code, rec.Body)
	}
	id := int64(body["id"].(float64))
	waitJob(t, h, id, store.JobSucceeded)
	j, _ := h.db.Jobs().Get(context.Background(), id)
	got, _ := h.db.Tapes().Get(context.Background(), j.TapeID)
	if got.Name != "copy" || got.RecordCount != 10 || got.Kind != store.KindImported || strings.Join(got.Tags, ",") != "a,b" {
		t.Fatalf("imported tape: %+v", got)
	}
	if left, _ := filepath.Glob(filepath.Join(h.srv.opts.TempDir, "*")); len(left) != 0 {
		t.Fatalf("temp files left: %v", left)
	}

	// Bad uploads are refused before a job starts, and leave nothing behind.
	if rec, _ = upload(t, h, nil, []byte("definitely not parquet")); rec.Code != 400 || !strings.Contains(rec.Body.String(), "not a Kassette tape file") {
		t.Fatalf("garbage: %d %s", rec.Code, rec.Body)
	}
	if rec, _ = upload(t, h, map[string]string{"name": "x"}, nil); rec.Code != 400 {
		t.Fatalf("no file: %d", rec.Code)
	}
	if rec, _ = h.do("POST", "/api/v1/tapes/import", map[string]string{"a": "b"}); rec.Code != 400 {
		t.Fatalf("json body: %d", rec.Code)
	}
	if left, _ := os.ReadDir(h.srv.opts.TempDir); len(left) != 0 {
		t.Fatalf("temp files left after bad uploads: %d", len(left))
	}

	// Mixtape export.
	mx, _ := h.db.Mixtapes().Create(context.Background(), store.Mixtape{Name: "mx", Parts: []store.MixtapePart{{TapeID: tp.ID}}})
	rec, _ = h.do("GET", "/api/v1/mixtapes/"+itoa(int(mx.ID))+"/export.parquet", nil)
	if rec.Code != 200 || rec.Body.Len() == 0 {
		t.Fatalf("mixtape export: %d", rec.Code)
	}
}
