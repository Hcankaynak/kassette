package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"kassette/internal/jobs"
	"kassette/internal/kafkax"
	"kassette/internal/secrets"
	"kassette/internal/store"
	"kassette/internal/store/sqlite"
)

type fakeAdmin struct {
	conn store.Connection
	fail bool
}

func (f *fakeAdmin) Test(context.Context) (kafkax.TestResult, error) {
	if f.fail {
		return kafkax.TestResult{}, errors.New("cannot reach brokers")
	}
	return kafkax.TestResult{BrokerCount: 3, TopicCount: 2, Topics: []string{"a", "b"}}, nil
}
func (f *fakeAdmin) Topics(_ context.Context, filter string, _ bool) ([]kafkax.TopicInfo, error) {
	return []kafkax.TopicInfo{{Name: "orders", Partitions: 6}, {Name: "filter=" + filter}}, nil
}
func (f *fakeAdmin) Groups(context.Context) ([]kafkax.GroupInfo, error) { return nil, nil }
func (f *fakeAdmin) Close()                                             {}

type harness struct {
	t    *testing.T
	srv  *Server
	last *fakeAdmin
	fail bool
	db   store.Store
}

func newHarness(t *testing.T) *harness {
	c, _ := secrets.New(bytes.Repeat([]byte{1}, 32))
	db, err := sqlite.Open(context.Background(), filepath.Join(t.TempDir(), "k.db"), c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	h := &harness{t: t, db: db}
	h.srv = New(Options{Store: db, Runner: jobs.NewRunner(db, jobs.NewBus(), nil), AdminFactory: func(c store.Connection) (KafkaAdmin, error) {
		h.last = &fakeAdmin{conn: c, fail: h.fail}
		return h.last, nil
	}})
	return h
}

func (h *harness) do(method, path string, body any) (*httptest.ResponseRecorder, map[string]any) {
	h.t.Helper()
	var rd *bytes.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	} else {
		rd = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, path, rd)
	rec := httptest.NewRecorder()
	h.srv.ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec, out
}

func validInput() map[string]any {
	return map[string]any{
		"name": "dev", "environment": "test", "bootstrap_servers": []string{"localhost:9092"},
		"security": "SASL_PLAIN", "sasl_username": "u", "sasl_password": "pw",
	}
}

func TestConnectionCRUDNeverLeaksSecrets(t *testing.T) {
	h := newHarness(t)
	rec, body := h.do("POST", "/api/v1/connections", validInput())
	if rec.Code != 201 {
		t.Fatalf("create: %d %s", rec.Code, rec.Body)
	}
	if strings.Contains(rec.Body.String(), "pw") || body["has_sasl_password"] != true {
		t.Fatalf("secret leaked or flag missing: %s", rec.Body)
	}
	id := int(body["id"].(float64))
	p := "/api/v1/connections/" + itoa(id)

	// Update without password keeps the stored one.
	in := validInput()
	delete(in, "sasl_password")
	in["name"] = "dev2"
	rec, body = h.do("PUT", p, in)
	if rec.Code != 200 || body["name"] != "dev2" || body["has_sasl_password"] != true {
		t.Fatalf("update: %d %s", rec.Code, rec.Body)
	}
	h.do("POST", p+"/test", nil)
	if h.last.conn.Secrets.SASLPassword != "pw" {
		t.Fatalf("stored secret not used for test: %+v", h.last.conn.Secrets)
	}

	// Empty string clears it.
	in["sasl_password"] = ""
	_, body = h.do("PUT", p, in)
	if body["has_sasl_password"] != false {
		t.Fatalf("password not cleared: %v", body)
	}

	rec, body = h.do("GET", "/api/v1/connections", nil)
	if rec.Code != 200 || len(body["items"].([]any)) != 1 {
		t.Fatalf("list: %s", rec.Body)
	}
	if rec, _ := h.do("DELETE", p, nil); rec.Code != 204 {
		t.Fatalf("delete: %d", rec.Code)
	}
	if rec, _ := h.do("GET", p, nil); rec.Code != 404 {
		t.Fatalf("get deleted: %d", rec.Code)
	}
}

func TestConnectionValidationAndConflict(t *testing.T) {
	h := newHarness(t)
	in := validInput()
	in["environment"] = "qa"
	rec, body := h.do("POST", "/api/v1/connections", in)
	if rec.Code != 400 || body["error"].(map[string]any)["details"].(map[string]any)["field"] != "environment" {
		t.Fatalf("want 400 environment: %d %s", rec.Code, rec.Body)
	}
	h.do("POST", "/api/v1/connections", validInput())
	if rec, _ := h.do("POST", "/api/v1/connections", validInput()); rec.Code != 409 {
		t.Fatalf("want 409, got %d", rec.Code)
	}
	in = validInput()
	in["unknown_field"] = 1
	if rec, _ := h.do("POST", "/api/v1/connections", in); rec.Code != 400 {
		t.Fatalf("unknown field: want 400, got %d", rec.Code)
	}
}

func TestTestUnsavedAndKafkaErrors(t *testing.T) {
	h := newHarness(t)
	rec, body := h.do("POST", "/api/v1/connections/test", map[string]any{"bootstrap_servers": []string{"k:9092"}})
	if rec.Code != 200 || body["broker_count"].(float64) != 3 {
		t.Fatalf("test unsaved: %d %s", rec.Code, rec.Body)
	}
	h.fail = true
	rec, body = h.do("POST", "/api/v1/connections/test", map[string]any{"bootstrap_servers": []string{"k:9092"}})
	if rec.Code != http.StatusBadGateway || body["error"].(map[string]any)["code"] != "kafka" {
		t.Fatalf("want 502 kafka: %d %s", rec.Code, rec.Body)
	}
}

func TestTopicsPassesFilter(t *testing.T) {
	h := newHarness(t)
	_, body := h.do("POST", "/api/v1/connections", validInput())
	id := itoa(int(body["id"].(float64)))
	rec, _ := h.do("GET", "/api/v1/connections/"+id+"/topics?q=ord", nil)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "filter=ord") {
		t.Fatalf("topics: %d %s", rec.Code, rec.Body)
	}
}

func TestHealthAndUnknownRoute(t *testing.T) {
	h := newHarness(t)
	if rec, _ := h.do("GET", "/healthz", nil); rec.Code != 200 {
		t.Fatal("healthz")
	}
	if rec, _ := h.do("GET", "/readyz", nil); rec.Code != 200 {
		t.Fatal("readyz")
	}
	if rec, _ := h.do("GET", "/api/v1/nope", nil); rec.Code != 404 {
		t.Fatal("unknown api route")
	}
	if rec, _ := h.do("GET", "/api/v1/system/storage", nil); rec.Code != 200 {
		t.Fatal("storage")
	}
}

func itoa(i int) string { b, _ := json.Marshal(i); return string(b) }
