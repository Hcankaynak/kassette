package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"kassette/internal/engine"
	"kassette/internal/jobs"
	"kassette/internal/store"
)

// anonymousUser is recorded as job creator until authentication lands.
const anonymousUser = "anonymous"

func (s *Server) startRecord(w http.ResponseWriter, r *http.Request) {
	var p engine.RecordParams
	if err := decodeJSON(r, &p); err != nil {
		s.fail(w, err)
		return
	}
	if err := p.Validate(time.Now()); err != nil {
		s.fail(w, err)
		return
	}
	if p.ConnectionID <= 0 {
		s.fail(w, &store.ValidationError{Field: "connection_id", Message: "is required"})
		return
	}
	conn, err := s.opts.Store.Connections().Get(r.Context(), p.ConnectionID)
	if err != nil {
		s.fail(w, err)
		return
	}
	rec := &engine.Recorder{Store: s.opts.Store, Log: s.opts.Log}
	j, err := s.opts.Runner.Start(jobs.Spec{
		Type: store.JobRecord, Params: p, ConnectionID: conn.ID, CreatedBy: anonymousUser,
	}, func(ctx context.Context, c *jobs.Control) (any, error) {
		sum, err := rec.Run(ctx, conn, p, c)
		if sum.TapeID == 0 && err != nil {
			return nil, err
		}
		return sum, err
	})
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, j)
}

func (s *Server) listJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := store.JobFilter{Type: store.JobType(q.Get("type")), Status: store.JobStatus(q.Get("status"))}
	f.Limit, _ = strconv.Atoi(q.Get("limit"))
	f.Before, _ = strconv.ParseInt(q.Get("before"), 10, 64)
	js, err := s.opts.Store.Jobs().List(r.Context(), f)
	if err != nil {
		s.fail(w, err)
		return
	}
	resp := map[string]any{"items": js}
	if f.Limit > 0 && len(js) == f.Limit {
		resp["next_before"] = js[len(js)-1].ID
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	j, err := s.opts.Store.Jobs().Get(r.Context(), id)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, j)
}

func (s *Server) jobMetrics(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
	ms, err := s.opts.Store.Jobs().Metrics(r.Context(), id, since)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": ms})
}

func (s *Server) jobReport(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	j, err := s.opts.Store.Jobs().Get(r.Context(), id)
	if err != nil {
		s.fail(w, err)
		return
	}
	ms, err := s.opts.Store.Jobs().Metrics(r.Context(), id, 0)
	if err != nil {
		s.fail(w, err)
		return
	}
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="kassette-job-%d.json"`, id))
	writeJSON(w, http.StatusOK, map[string]any{"job": j, "metrics": ms})
}

func (s *Server) jobControl(action string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := pathID(r)
		if err != nil {
			s.fail(w, err)
			return
		}
		if action == "stop" {
			err = s.opts.Runner.Stop(id)
		} else {
			err = s.opts.Runner.Cancel(id)
		}
		if errors.Is(err, jobs.ErrNotRunning) {
			writeError(w, http.StatusConflict, "not_running", fmt.Sprintf("job %d is not running", id), nil)
			return
		}
		if err != nil {
			s.fail(w, err)
			return
		}
		s.opts.Log.Info("job "+action+" requested", "id", id)
		w.WriteHeader(http.StatusAccepted)
	}
}

func (s *Server) stopAllJobs(w http.ResponseWriter, _ *http.Request) {
	n := s.opts.Runner.StopAll()
	s.opts.Log.Warn("stop all jobs requested", "cancelled", n)
	writeJSON(w, http.StatusOK, map[string]int{"cancelled": n})
}

// ---------------------------------------------------------------- SSE

func sseHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no") // nginx ingress: do not buffer
	w.WriteHeader(http.StatusOK)
}

func sseSend(w http.ResponseWriter, event string, data any) error {
	b, err := json.Marshal(data)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b); err != nil {
		return err
	}
	return http.NewResponseController(w).Flush()
}

func (s *Server) sseLoop(w http.ResponseWriter, r *http.Request, ch <-chan jobs.Event) {
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
			if http.NewResponseController(w).Flush() != nil {
				return
			}
		case e, ok := <-ch:
			if !ok {
				return
			}
			if sseSend(w, string(e.Type), e) != nil {
				return
			}
		}
	}
}

// jobEvents streams one job: a "job" snapshot first, then status / sample / log events.
func (s *Server) jobEvents(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	ch, unsub := s.opts.Runner.Bus().Subscribe(id) // subscribe before the snapshot: no gap
	defer unsub()
	j, err := s.opts.Store.Jobs().Get(r.Context(), id)
	if err != nil {
		s.fail(w, err)
		return
	}
	sseHeaders(w)
	if sseSend(w, "job", j) != nil {
		return
	}
	s.sseLoop(w, r, ch)
}

// events streams status changes of all jobs (job lists, running indicator).
func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	ch, unsub := s.opts.Runner.Bus().Subscribe(0)
	defer unsub()
	sseHeaders(w)
	if sseSend(w, "hello", map[string]any{"running": s.opts.Runner.Running()}) != nil {
		return
	}
	s.sseLoop(w, r, ch)
}
