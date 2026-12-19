package api

import (
	"net/http"
	"time"

	"kassette/internal/store"
)

type tapeDTO struct {
	ID             int64             `json:"id"`
	Name           string            `json:"name"`
	Description    string            `json:"description"`
	Status         string            `json:"status"`
	Kind           string            `json:"kind"`
	SourceConnID   int64             `json:"source_connection_id,omitempty"`
	SourceConnName string            `json:"source_connection_name"`
	ParentTapeID   int64             `json:"parent_tape_id,omitempty"`
	TsMinMs        int64             `json:"ts_min_ms"`
	TsMaxMs        int64             `json:"ts_max_ms"`
	RecordCount    int64             `json:"record_count"`
	SizeBytes      int64             `json:"size_bytes"`
	Tags           []string          `json:"tags"`
	Topics         []store.TapeTopic `json:"topics"`
	CreatedAt      string            `json:"created_at"`
}

func toTapeDTO(t store.Tape) tapeDTO {
	return tapeDTO{
		ID: t.ID, Name: t.Name, Description: t.Description, Status: string(t.Status), Kind: string(t.Kind),
		SourceConnID: t.SourceConnID, SourceConnName: t.SourceConnName, ParentTapeID: t.ParentTapeID,
		TsMinMs: t.TsMinMs, TsMaxMs: t.TsMaxMs, RecordCount: t.RecordCount, SizeBytes: t.SizeBytes,
		Tags: t.Tags, Topics: t.Topics, CreatedAt: t.CreatedAt.Format(time.RFC3339),
	}
}

func (s *Server) listTapes(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	ts, err := s.opts.Store.Tapes().List(r.Context(), store.TapeFilter{Query: q.Get("q"), Tag: q.Get("tag")})
	if err != nil {
		s.fail(w, err)
		return
	}
	out := make([]tapeDTO, 0, len(ts))
	for _, t := range ts {
		out = append(out, toTapeDTO(t))
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": out})
}

func (s *Server) getTape(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	t, err := s.opts.Store.Tapes().Get(r.Context(), id)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toTapeDTO(t))
}
