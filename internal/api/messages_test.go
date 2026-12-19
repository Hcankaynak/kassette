package api

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/url"
	"testing"

	"kassette/internal/store"
)

func seedTape(t *testing.T, s store.Store, name string, n int) store.Tape {
	ctx := context.Background()
	tp, err := s.Tapes().Create(ctx, store.Tape{Name: name})
	if err != nil {
		t.Fatal(err)
	}
	w, _ := s.Tapes().NewWriter(ctx, tp.ID, []store.TapeTopic{{Topic: "orders", Partitions: 2}})
	var ms []store.Message
	for i := 0; i < n; i++ {
		m := store.Message{Topic: "orders", Partition: int32(i % 2), Offset: int64(i), TimestampMs: int64(1000 + i),
			Key: []byte(fmt.Sprintf("k%d", i%5)), Value: []byte(fmt.Sprintf(`{"id":%d,"status":"%s"}`, i, []string{"new", "paid"}[i%2])),
			Headers: []store.Header{{Key: "trace", Value: []byte("t")}}}
		if i == 3 {
			m.Value = nil // tombstone
		}
		if i == 4 {
			m.Value = []byte{0, 1, 2, 0xff}
		}
		ms = append(ms, m)
	}
	if err := w.Append(ctx, ms); err != nil {
		t.Fatal(err)
	}
	tp, _ = w.Close(ctx, store.TapeComplete)
	return tp
}

func TestPreview(t *testing.T) {
	if s, bin := preview([]byte("a\n  b\tc"), 100); s != "a b c" || bin {
		t.Fatalf("%q %v", s, bin)
	}
	if s, _ := preview([]byte("héllo wörld"), 2); s != "h…" {
		t.Fatalf("rune cut: %q", s)
	}
	if s, bin := preview([]byte{0, 1, 0xab}, 100); s != "0001ab" || !bin {
		t.Fatalf("hex: %q", s)
	}
	if s, bin := preview(nil, 10); s != "" || bin {
		t.Fatal("nil")
	}
}

func TestTapeMessagesAPI(t *testing.T) {
	h := newHarness(t)
	tp := seedTape(t, h.db, "t1", 30)
	base := fmt.Sprintf("/api/v1/tapes/%d/messages", tp.ID)

	// Paging.
	rec, body := h.do("GET", base+"?limit=12", nil)
	if rec.Code != 200 || len(body["items"].([]any)) != 12 || body["next_cursor"] != "11" {
		t.Fatalf("page1: %d %v", rec.Code, body["next_cursor"])
	}
	_, body = h.do("GET", base+"?limit=12&cursor=23", nil)
	if len(body["items"].([]any)) != 6 || body["next_cursor"] != nil {
		t.Fatalf("last page: %v", body)
	}

	// Preview flags.
	_, body = h.do("GET", base+"?limit=5", nil)
	items := body["items"].([]any)
	if it := items[3].(map[string]any); it["value_null"] != true {
		t.Fatalf("tombstone: %v", it)
	}
	if it := items[4].(map[string]any); it["value_binary"] != true || it["value_preview"] != "000102ff" {
		t.Fatalf("binary: %v", it)
	}
	if it := items[0].(map[string]any); it["value_json"] != true || it["header_count"] != 1.0 {
		t.Fatalf("json: %v", it)
	}

	// Filters and count.
	q := url.Values{"jsonpath": {"$.status"}, "jsonpath_eq": {"paid"}, "key": {"k1"}}
	_, body = h.do("GET", base+"/count?"+q.Encode(), nil)
	if body["count"] != 3.0 { // i = 1, 11, 21 (odd and i%5==1)
		t.Fatalf("count: %v", body)
	}
	_, body = h.do("GET", base+"?partition=0&from_ms=1010&to_ms=1020", nil)
	if len(body["items"].([]any)) != 5 {
		t.Fatalf("partition/time: %v", body)
	}
	for _, bad := range []string{"?jsonpath=$..x", "?partition=x", "?key=a&key_mode=regex", "?from_ms=5&to_ms=1", "?cursor=zz"} {
		if rec, _ := h.do("GET", base+bad, nil); rec.Code != 400 {
			t.Errorf("%s: %d", bad, rec.Code)
		}
	}
	if rec, _ := h.do("GET", "/api/v1/tapes/999/messages", nil); rec.Code != 404 {
		t.Fatalf("missing tape: %d", rec.Code)
	}

	// Full message.
	rec, body = h.do("GET", base+"/4", nil)
	if rec.Code != 200 || body["value"] != base64.StdEncoding.EncodeToString([]byte{0, 1, 2, 0xff}) || body["key"] != "azQ=" {
		t.Fatalf("message: %v", body)
	}
	if _, body = h.do("GET", base+"/3", nil); body["value"] != nil {
		t.Fatal("tombstone value should be null")
	}
	if rec, _ := h.do("GET", base+"/99", nil); rec.Code != 404 {
		t.Fatal("missing message")
	}

	// Edit a copy.
	rec, body = h.do("POST", base+"/2/edits", map[string]any{
		"key": base64.StdEncoding.EncodeToString([]byte("new-key")), "value": base64.StdEncoding.EncodeToString([]byte(`{"id":2,"x":1}`)),
		"headers": []map[string]any{{"key": "h", "value": nil}},
	})
	if rec.Code != 201 {
		t.Fatalf("edit: %d %v", rec.Code, body)
	}
	et := body["tape"].(map[string]any)
	if et["kind"] != "edited" || et["parent_tape_id"] != float64(tp.ID) || et["record_count"] != 1.0 {
		t.Fatalf("edits tape: %v", et)
	}
	if _, orig := h.do("GET", base+"/2", nil); orig["key"] != base64.StdEncoding.EncodeToString([]byte("k2")) {
		t.Fatal("source changed")
	}
}

func TestTapeMaintenanceAPI(t *testing.T) {
	h := newHarness(t)
	tp := seedTape(t, h.db, "t1", 10)
	path := fmt.Sprintf("/api/v1/tapes/%d", tp.ID)

	rec, body := h.do("PATCH", path, map[string]any{"name": "renamed", "tags": []string{"a"}})
	if rec.Code != 200 || body["name"] != "renamed" || len(body["tags"].([]any)) != 1 {
		t.Fatalf("patch: %d %v", rec.Code, body)
	}
	if rec, _ := h.do("PATCH", path, map[string]any{"name": ""}); rec.Code != 400 {
		t.Fatal("empty name")
	}
	rec, body = h.do("POST", path+"/duplicate", map[string]any{"name": "copy"})
	if rec.Code != 201 || body["name"] != "copy" || body["record_count"] != 10.0 {
		t.Fatalf("duplicate: %v", body)
	}
	dupID := int64(body["id"].(float64))
	if rec, _ := h.do("POST", path+"/duplicate", nil); rec.Code != 201 {
		t.Fatalf("duplicate without body: %d", rec.Code)
	}

	// Mixtapes.
	parts := []map[string]any{
		{"tape_id": tp.ID, "filter": map[string]any{"seqs": [][2]int64{{0, 4}}}},
		{"tape_id": dupID, "filter": map[string]any{"jsonpath": "status", "jsonpath_eq": "paid"}},
	}
	_, body = h.do("POST", "/api/v1/mixtapes/count", map[string]any{"parts": parts})
	if body["count"] != 9.0 { // 5 + odd of 10 minus tombstone (3)
		t.Fatalf("count parts: %v", body)
	}
	rec, body = h.do("POST", "/api/v1/mixtapes", map[string]any{"name": "mix", "parts": parts})
	if rec.Code != 201 || body["record_count"] != 9.0 {
		t.Fatalf("create mixtape: %d %v", rec.Code, body)
	}
	mixPath := fmt.Sprintf("/api/v1/mixtapes/%d", int64(body["id"].(float64)))
	if rec, _ := h.do("POST", "/api/v1/mixtapes", map[string]any{"name": "mix", "parts": parts}); rec.Code != 409 {
		t.Fatal("duplicate mixtape name")
	}
	if rec, _ := h.do("POST", "/api/v1/mixtapes", map[string]any{"name": "x", "parts": []any{}}); rec.Code != 400 {
		t.Fatal("empty mixtape")
	}
	rec, body = h.do("POST", mixPath+"/parts", map[string]any{"parts": []map[string]any{{"tape_id": tp.ID, "filter": map[string]any{"seqs": [][2]int64{{9, 9}}}}}})
	if rec.Code != 200 || body["record_count"] != 10.0 || len(body["parts"].([]any)) != 3 {
		t.Fatalf("add parts: %v", body)
	}
	_, body = h.do("GET", mixPath+"/messages?limit=4", nil)
	if len(body["items"].([]any)) != 4 || body["next_cursor"] == nil {
		t.Fatalf("mixtape page: %v", body)
	}
	_, body = h.do("GET", mixPath+"/messages?limit=100&cursor="+url.QueryEscape(body["next_cursor"].(string)), nil)
	if len(body["items"].([]any)) != 6 {
		t.Fatalf("mixtape page 2: %v", body)
	}
	if _, body = h.do("GET", "/api/v1/mixtapes", nil); len(body["items"].([]any)) != 1 {
		t.Fatal("list mixtapes")
	}

	// Delete protection.
	rec, body = h.do("DELETE", path, nil)
	if rec.Code != http.StatusConflict || body["error"].(map[string]any)["code"] != "in_use" {
		t.Fatalf("delete in use: %d %v", rec.Code, body)
	}
	if rec, _ := h.do("DELETE", path+"?force=true", nil); rec.Code != 204 {
		t.Fatalf("force delete: %d", rec.Code)
	}
	if _, body = h.do("GET", mixPath, nil); len(body["parts"].([]any)) != 1 {
		t.Fatalf("mixtape after delete: %v", body)
	}
	if rec, _ := h.do("DELETE", mixPath, nil); rec.Code != 204 {
		t.Fatal("delete mixtape")
	}
}
