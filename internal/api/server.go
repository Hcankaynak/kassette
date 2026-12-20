// Package api exposes the REST (JSON) and SSE endpoints. Handlers are thin:
// they translate HTTP to store / engine calls and back.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"time"

	"kassette/internal/engine"
	"kassette/internal/jobs"
	"kassette/internal/kafkax"
	"kassette/internal/secrets"
	"kassette/internal/store"
)

// KafkaAdmin is the subset of kafkax.Admin used by the API (fakeable in tests).
type KafkaAdmin interface {
	Test(ctx context.Context) (kafkax.TestResult, error)
	Topics(ctx context.Context, filter string, isRegex bool) ([]kafkax.TopicInfo, error)
	Groups(ctx context.Context) ([]kafkax.GroupInfo, error)
	Close()
}

// AdminFactory creates a KafkaAdmin for a connection.
type AdminFactory func(store.Connection) (KafkaAdmin, error)

// DefaultAdminFactory uses kafkax.
func DefaultAdminFactory(c store.Connection) (KafkaAdmin, error) { return kafkax.NewAdmin(c) }

// Options configures the server.
type Options struct {
	Store        store.Store
	Log          *slog.Logger
	Static       http.Handler // SPA handler; nil = none
	AdminFactory AdminFactory
	Runner       *jobs.Runner
	// Metrics serves /metrics (Prometheus); nil = not exposed.
	Metrics http.Handler
	// TempDir holds uploads while they are imported (on the data volume).
	TempDir string
	// Player is the template for replays (tests inject fakes); nil = Kafka.
	Player       *engine.Player
	Version      string
	KafkaTimeout time.Duration // per admin call; default 15s
}

// Server is the HTTP API.
type Server struct {
	opts Options
	mux  *http.ServeMux
}

// New builds the server and its routes.
func New(o Options) *Server {
	if o.Log == nil {
		o.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if o.AdminFactory == nil {
		o.AdminFactory = DefaultAdminFactory
	}
	if o.KafkaTimeout == 0 {
		o.KafkaTimeout = 15 * time.Second
	}
	s := &Server{opts: o, mux: http.NewServeMux()}
	s.routes()
	return s
}

func (s *Server) routes() {
	m := s.mux
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	m.HandleFunc("GET /readyz", s.readyz)
	if s.opts.Metrics != nil {
		m.Handle("GET /metrics", s.opts.Metrics)
	}

	const v1 = "/api/v1"
	m.HandleFunc("GET "+v1+"/connections", s.listConnections)
	m.HandleFunc("POST "+v1+"/connections", s.createConnection)
	m.HandleFunc("POST "+v1+"/connections/test", s.testUnsavedConnection)
	m.HandleFunc("GET "+v1+"/connections/{id}", s.getConnection)
	m.HandleFunc("PUT "+v1+"/connections/{id}", s.updateConnection)
	m.HandleFunc("DELETE "+v1+"/connections/{id}", s.deleteConnection)
	m.HandleFunc("POST "+v1+"/connections/{id}/test", s.testConnection)
	m.HandleFunc("GET "+v1+"/connections/{id}/topics", s.connectionTopics)
	m.HandleFunc("GET "+v1+"/connections/{id}/groups", s.connectionGroups)

	m.HandleFunc("GET "+v1+"/tapes", s.listTapes)
	m.HandleFunc("GET "+v1+"/tapes/{id}", s.getTape)
	m.HandleFunc("PATCH "+v1+"/tapes/{id}", s.updateTape)
	m.HandleFunc("DELETE "+v1+"/tapes/{id}", s.deleteTape)
	m.HandleFunc("POST "+v1+"/tapes/{id}/duplicate", s.duplicateTape)
	m.HandleFunc("GET "+v1+"/tapes/{id}/messages", s.tapeMessages)
	m.HandleFunc("GET "+v1+"/tapes/{id}/messages/count", s.tapeMessageCount)
	m.HandleFunc("GET "+v1+"/tapes/{id}/messages/{seq}", s.tapeMessage)
	m.HandleFunc("POST "+v1+"/tapes/{id}/messages/{seq}/edits", s.saveEdit)
	m.HandleFunc("GET "+v1+"/tapes/{id}/export.parquet", s.exportParquet("tape"))
	m.HandleFunc("POST "+v1+"/tapes/import", s.importTape)

	m.HandleFunc("GET "+v1+"/mixtapes", s.listMixtapes)
	m.HandleFunc("POST "+v1+"/mixtapes", s.createMixtape)
	m.HandleFunc("POST "+v1+"/mixtapes/count", s.countParts)
	m.HandleFunc("GET "+v1+"/mixtapes/{id}", s.getMixtape)
	m.HandleFunc("PUT "+v1+"/mixtapes/{id}", s.updateMixtape)
	m.HandleFunc("DELETE "+v1+"/mixtapes/{id}", s.deleteMixtape)
	m.HandleFunc("POST "+v1+"/mixtapes/{id}/parts", s.addMixtapeParts)
	m.HandleFunc("GET "+v1+"/mixtapes/{id}/messages", s.mixtapeMessages)
	m.HandleFunc("GET "+v1+"/mixtapes/{id}/export.parquet", s.exportParquet("mixtape"))

	m.HandleFunc("POST "+v1+"/jobs/record", s.startRecord)
	m.HandleFunc("POST "+v1+"/jobs/play", s.startPlay)
	m.HandleFunc("POST "+v1+"/jobs/play/dry-run", s.playDryRun)
	m.HandleFunc("GET "+v1+"/jobs/play/source", s.playSource)
	m.HandleFunc("POST "+v1+"/jobs/stop-all", s.stopAllJobs)
	m.HandleFunc("GET "+v1+"/jobs", s.listJobs)
	m.HandleFunc("GET "+v1+"/jobs/{id}", s.getJob)
	m.HandleFunc("GET "+v1+"/jobs/{id}/metrics", s.jobMetrics)
	m.HandleFunc("GET "+v1+"/jobs/{id}/report.json", s.jobReport)
	m.HandleFunc("GET "+v1+"/jobs/{id}/events", s.jobEvents)
	m.HandleFunc("POST "+v1+"/jobs/{id}/stop", s.jobControl("stop"))
	m.HandleFunc("POST "+v1+"/jobs/{id}/cancel", s.jobControl("cancel"))
	m.HandleFunc("GET "+v1+"/events", s.events)

	m.HandleFunc("GET "+v1+"/system/storage", s.systemStorage)
	m.HandleFunc("GET "+v1+"/system/info", s.systemInfo)

	m.HandleFunc(v1+"/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "no such endpoint: "+r.Method+" "+r.URL.Path, nil)
	})
	if s.opts.Static != nil {
		m.Handle("/", s.opts.Static)
	}
}

// ServeHTTP implements http.Handler with panic recovery and request logging.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	sw := &statusWriter{ResponseWriter: w, status: 200}
	defer func() {
		if rec := recover(); rec != nil {
			s.opts.Log.Error("panic", "err", rec, "path", r.URL.Path, "stack", string(debug.Stack()))
			writeError(sw, http.StatusInternalServerError, "internal", "internal error", nil)
		}
		if r.URL.Path != "/healthz" && r.URL.Path != "/readyz" && r.URL.Path != "/metrics" {
			s.opts.Log.Debug("http", "method", r.Method, "path", r.URL.Path, "status", sw.status, "dur", time.Since(start))
		}
	}()
	s.mux.ServeHTTP(sw, r)
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int)        { w.status = code; w.ResponseWriter.WriteHeader(code) }
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.opts.Store.Ping(ctx); err != nil {
		http.Error(w, "db: "+err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Write([]byte("ok"))
}

func (s *Server) systemStorage(w http.ResponseWriter, r *http.Request) {
	st, err := s.opts.Store.Stats(r.Context())
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) systemInfo(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"version": s.opts.Version})
}

// ---------------------------------------------------------------- helpers

type errorBody struct {
	Error struct {
		Code    string         `json:"code"`
		Message string         `json:"message"`
		Details map[string]any `json:"details,omitempty"`
	} `json:"error"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, msg string, details map[string]any) {
	var b errorBody
	b.Error.Code, b.Error.Message, b.Error.Details = code, msg, details
	writeJSON(w, status, b)
}

// fail maps domain errors to HTTP responses.
func (s *Server) fail(w http.ResponseWriter, err error) {
	var ve *store.ValidationError
	switch {
	case errors.As(err, &ve):
		writeError(w, http.StatusBadRequest, "validation", ve.Error(), map[string]any{"field": ve.Field})
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error(), nil)
	case errors.Is(err, store.ErrConflict):
		writeError(w, http.StatusConflict, "conflict", err.Error(), nil)
	case errors.Is(err, engine.ErrKafka):
		writeError(w, http.StatusBadGateway, "kafka", err.Error(), nil)
	case errors.Is(err, secrets.ErrNoKey):
		writeError(w, http.StatusBadRequest, "no_secret_key", err.Error(), nil)
	default:
		s.opts.Log.Error("request failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal", err.Error(), nil)
	}
}

func decodeJSON(r *http.Request, v any) error { return decodeJSONLimit(r, v, 1<<20) }

func decodeJSONLimit(r *http.Request, v any, limit int64) error {
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, limit))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return &store.ValidationError{Field: "body", Message: "invalid JSON: " + err.Error()}
	}
	return nil
}

func pathID(r *http.Request) (int64, error) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		return 0, &store.ValidationError{Field: "id", Message: "must be a positive integer"}
	}
	return id, nil
}
