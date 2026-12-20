package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"kassette/internal/engine"
	"kassette/internal/jobs"
	"kassette/internal/store"
)

// player returns a fresh Player configured like the template.
func (s *Server) player() *engine.Player {
	pl := &engine.Player{}
	if s.opts.Player != nil {
		*pl = *s.opts.Player
	}
	pl.Store, pl.Log = s.opts.Store, s.opts.Log
	return pl
}

// playTarget validates p and loads its target connection.
func (s *Server) playTarget(r *http.Request, p *engine.PlayParams) (store.Connection, error) {
	if err := p.Validate(); err != nil {
		return store.Connection{}, err
	}
	if p.ConnectionID <= 0 {
		return store.Connection{}, &store.ValidationError{Field: "connection_id", Message: "choose a target connection"}
	}
	conn, err := s.opts.Store.Connections().Get(r.Context(), p.ConnectionID)
	if err != nil {
		return conn, err
	}
	return conn, engine.CheckTarget(conn)
}

// startPlay runs the preflight synchronously, so a missing topic or a
// partition mismatch is reported to the form instead of as a failed job.
func (s *Server) startPlay(w http.ResponseWriter, r *http.Request) {
	var p engine.PlayParams
	if err := decodeJSON(r, &p); err != nil {
		s.fail(w, err)
		return
	}
	conn, err := s.playTarget(r, &p)
	if err != nil {
		s.fail(w, err)
		return
	}
	pl := s.player()
	src, pf, err := pl.Prepare(r.Context(), conn, &p)
	if err != nil {
		s.fail(w, err)
		return
	}
	var ve *store.ValidationError
	if err := pf.Err(); errors.As(err, &ve) {
		writeError(w, http.StatusBadRequest, "preflight", ve.Message, map[string]any{"field": "topic_map", "preflight": pf})
		return
	}
	j, err := s.opts.Runner.Start(jobs.Spec{
		Type: store.JobPlay, Params: p, ConnectionID: conn.ID,
		TapeID: src.Ref.TapeID, MixtapeID: src.Ref.MixtapeID, CreatedBy: anonymousUser,
	}, func(ctx context.Context, c *jobs.Control) (any, error) {
		sum, err := pl.Run(ctx, conn, p, c)
		return sum, err
	})
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, j)
}

type dryRunRequest struct {
	engine.PlayParams
	N int `json:"n,omitempty"`
}

// playDryRun returns the preflight and the first n records as they would be
// sent. Preflight problems are reported in the body, not as an error, so the
// form can show them next to the preview.
func (s *Server) playDryRun(w http.ResponseWriter, r *http.Request) {
	var req dryRunRequest
	if err := decodeJSON(r, &req); err != nil {
		s.fail(w, err)
		return
	}
	conn, err := s.playTarget(r, &req.PlayParams)
	if err != nil {
		s.fail(w, err)
		return
	}
	dr, err := s.player().DryRun(r.Context(), conn, req.PlayParams, req.N)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, dr)
}

// playSource describes a tape or mixtape as a play source (topics, partitions
// used, message count, time range) for the topic mapping table.
func (s *Server) playSource(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var ref engine.SourceRef
	ref.TapeID, _ = strconv.ParseInt(q.Get("tape_id"), 10, 64)
	ref.MixtapeID, _ = strconv.ParseInt(q.Get("mixtape_id"), 10, 64)
	src, err := engine.LoadSource(r.Context(), s.opts.Store, ref)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, src)
}
