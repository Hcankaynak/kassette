package api

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"kassette/internal/store"
)

// ---------------------------------------------------------------- previews

const (
	keyPreviewBytes   = 120
	valuePreviewBytes = 300
	hexPreviewBytes   = 24
)

// isText reports whether b is UTF-8 without control characters other than
// tab and newlines.
func isText(b []byte) bool {
	if !utf8.Valid(b) {
		return false
	}
	for _, r := range string(b) {
		if unicode.IsControl(r) && r != '\n' && r != '\r' && r != '\t' {
			return false
		}
	}
	return true
}

// preview returns a one-line display string for b and whether b is binary.
// Text is cut at a rune boundary; binary data is shown as hex.
func preview(b []byte, max int) (string, bool) {
	if b == nil {
		return "", false
	}
	if isText(b) {
		s := string(b)
		if len(s) > max {
			cut := max
			for cut > 0 && !utf8.RuneStart(s[cut]) {
				cut--
			}
			s = s[:cut] + "…"
		}
		return strings.Join(strings.Fields(s), " "), false
	}
	n := len(b)
	if n > hexPreviewBytes {
		n = hexPreviewBytes
	}
	s := hex.EncodeToString(b[:n])
	if len(b) > n {
		s += "…"
	}
	return s, true
}

type messagePreviewDTO struct {
	TapeID       int64  `json:"tape_id"`
	Seq          int64  `json:"seq"`
	Topic        string `json:"topic"`
	Partition    int32  `json:"partition"`
	Offset       int64  `json:"offset"`
	TimestampMs  int64  `json:"timestamp_ms"`
	KeyPreview   string `json:"key_preview"`
	KeyNull      bool   `json:"key_null"`
	KeyBinary    bool   `json:"key_binary"`
	KeySize      int    `json:"key_size"`
	ValuePreview string `json:"value_preview"`
	ValueNull    bool   `json:"value_null"`
	ValueBinary  bool   `json:"value_binary"`
	ValueJSON    bool   `json:"value_json"`
	ValueSize    int    `json:"value_size"`
	HeaderCount  int    `json:"header_count"`
}

func toPreview(m store.Message) messagePreviewDTO {
	d := messagePreviewDTO{TapeID: m.TapeID, Seq: m.Seq, Topic: m.Topic, Partition: m.Partition, Offset: m.Offset,
		TimestampMs: m.TimestampMs, KeyNull: m.Key == nil, KeySize: len(m.Key), ValueNull: m.Value == nil,
		ValueSize: len(m.Value), HeaderCount: len(m.Headers)}
	d.KeyPreview, d.KeyBinary = preview(m.Key, keyPreviewBytes)
	d.ValuePreview, d.ValueBinary = preview(m.Value, valuePreviewBytes)
	d.ValueJSON = len(m.Value) > 0 && json.Valid(m.Value)
	return d
}

type headerDTO struct {
	Key   string `json:"key"`
	Value []byte `json:"value"` // base64; null = null header value
}

type messageDTO struct {
	messagePreviewDTO
	Key     []byte      `json:"key"`   // base64; null = null key
	Value   []byte      `json:"value"` // base64; null = tombstone
	Headers []headerDTO `json:"headers"`
}

func toMessageDTO(m store.Message) messageDTO {
	d := messageDTO{messagePreviewDTO: toPreview(m), Key: m.Key, Value: m.Value, Headers: []headerDTO{}}
	for _, h := range m.Headers {
		d.Headers = append(d.Headers, headerDTO{Key: h.Key, Value: h.Value})
	}
	return d
}

// ---------------------------------------------------------------- filters

// filterFromQuery reads a MessageFilter from URL parameters:
// topic (repeatable), partition, key, key_mode, from_ms, to_ms, text,
// jsonpath, jsonpath_eq (present = compare, even when empty).
func filterFromQuery(q url.Values) (store.MessageFilter, error) {
	var f store.MessageFilter
	for _, t := range q["topic"] {
		if t = strings.TrimSpace(t); t != "" {
			f.Topics = append(f.Topics, t)
		}
	}
	intParam := func(name string) (int64, bool, error) {
		v := strings.TrimSpace(q.Get(name))
		if v == "" {
			return 0, false, nil
		}
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return 0, false, &store.ValidationError{Field: name, Message: "must be an integer"}
		}
		return n, true, nil
	}
	if n, ok, err := intParam("partition"); err != nil {
		return f, err
	} else if ok {
		p := int32(n)
		f.Partition = &p
	}
	var err error
	if f.FromMs, _, err = intParam("from_ms"); err != nil {
		return f, err
	}
	if f.ToMs, _, err = intParam("to_ms"); err != nil {
		return f, err
	}
	f.Key = q.Get("key")
	f.KeyMode = store.KeyMode(q.Get("key_mode"))
	f.Text = q.Get("text")
	f.JSONPath = strings.TrimSpace(q.Get("jsonpath"))
	if q.Has("jsonpath_eq") && f.JSONPath != "" {
		v := q.Get("jsonpath_eq")
		f.JSONEq = &v
	}
	return f, f.Validate()
}

func limitParam(q url.Values, def, max int) int {
	n, err := strconv.Atoi(q.Get("limit"))
	if err != nil || n <= 0 {
		return def
	}
	if n > max {
		return max
	}
	return n
}

// ---------------------------------------------------------------- handlers

func (s *Server) tapeMessages(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	q := r.URL.Query()
	f, err := filterFromQuery(q)
	if err != nil {
		s.fail(w, err)
		return
	}
	after := int64(-1)
	if c := q.Get("cursor"); c != "" {
		if after, err = strconv.ParseInt(c, 10, 64); err != nil {
			s.fail(w, &store.ValidationError{Field: "cursor", Message: "invalid"})
			return
		}
	}
	limit := limitParam(q, 100, 1000)
	if _, err := s.opts.Store.Tapes().Get(r.Context(), id); err != nil {
		s.fail(w, err)
		return
	}
	ms, err := s.opts.Store.Tapes().Messages(r.Context(), id, store.MessageQuery{AfterSeq: after, Limit: limit, Filter: f})
	if err != nil {
		s.fail(w, err)
		return
	}
	items := make([]messagePreviewDTO, len(ms))
	for i, m := range ms {
		items[i] = toPreview(m)
	}
	resp := map[string]any{"items": items}
	if len(ms) == limit {
		resp["next_cursor"] = strconv.FormatInt(ms[len(ms)-1].Seq, 10)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) tapeMessageCount(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	f, err := filterFromQuery(r.URL.Query())
	if err != nil {
		s.fail(w, err)
		return
	}
	n, err := s.opts.Store.Tapes().CountMessages(r.Context(), id, f)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int64{"count": n})
}

func seqParam(r *http.Request) (int64, error) {
	n, err := strconv.ParseInt(r.PathValue("seq"), 10, 64)
	if err != nil || n < 0 {
		return 0, &store.ValidationError{Field: "seq", Message: "must be a non-negative integer"}
	}
	return n, nil
}

func (s *Server) tapeMessage(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	seq, err := seqParam(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	m, err := s.opts.Store.Tapes().GetMessage(r.Context(), id, seq)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toMessageDTO(m))
}

type editInput struct {
	Key     []byte      `json:"key"`
	Value   []byte      `json:"value"`
	Headers []headerDTO `json:"headers"`
}

func (s *Server) saveEdit(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	seq, err := seqParam(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	var in editInput
	if err := decodeJSONLimit(r, &in, 32<<20); err != nil {
		s.fail(w, err)
		return
	}
	e := store.EditedMessage{Key: in.Key, Value: in.Value}
	for _, h := range in.Headers {
		e.Headers = append(e.Headers, store.Header{Key: h.Key, Value: h.Value})
	}
	t, m, err := s.opts.Store.Tapes().SaveEdit(r.Context(), id, seq, e)
	if err != nil {
		s.fail(w, err)
		return
	}
	s.opts.Log.Info("message edited", "source_tape", id, "seq", seq, "edits_tape", t.ID, "new_seq", m.Seq)
	writeJSON(w, http.StatusCreated, map[string]any{"tape": toTapeDTO(t), "message": toMessageDTO(m)})
}

// ---------------------------------------------------------------- tape maintenance

type tapeUpdateInput struct {
	Name        *string   `json:"name"`
	Description *string   `json:"description"`
	Tags        *[]string `json:"tags"`
}

func (s *Server) updateTape(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	var in tapeUpdateInput
	if err := decodeJSON(r, &in); err != nil {
		s.fail(w, err)
		return
	}
	t, err := s.opts.Store.Tapes().Update(r.Context(), id, store.TapeUpdate{Name: in.Name, Description: in.Description, Tags: in.Tags})
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toTapeDTO(t))
}

func (s *Server) deleteTape(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	force := r.URL.Query().Get("force") == "true"
	err = s.opts.Store.Tapes().Delete(r.Context(), id, force)
	var inUse *store.InUseError
	if errors.As(err, &inUse) {
		writeError(w, http.StatusConflict, "in_use", inUse.Error(), map[string]any{"used_by": inUse.By})
		return
	}
	if err != nil {
		s.fail(w, err)
		return
	}
	s.opts.Log.Info("tape deleted", "id", id, "force", force)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) duplicateTape(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	var in struct {
		Name string `json:"name"`
	}
	if r.ContentLength != 0 {
		if err := decodeJSON(r, &in); err != nil {
			s.fail(w, err)
			return
		}
	}
	t, err := s.opts.Store.Tapes().Duplicate(r.Context(), id, in.Name)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, toTapeDTO(t))
}

// ---------------------------------------------------------------- mixtapes

type mixtapeDTO struct {
	ID          int64               `json:"id"`
	Name        string              `json:"name"`
	Description string              `json:"description"`
	Parts       []store.MixtapePart `json:"parts"`
	RecordCount int64               `json:"record_count"`
	CreatedAt   string              `json:"created_at"`
	UpdatedAt   string              `json:"updated_at"`
}

func toMixtapeDTO(m store.Mixtape) mixtapeDTO {
	return mixtapeDTO{ID: m.ID, Name: m.Name, Description: m.Description, Parts: m.Parts, RecordCount: m.RecordCount,
		CreatedAt: m.CreatedAt.Format("2006-01-02T15:04:05Z07:00"), UpdatedAt: m.UpdatedAt.Format("2006-01-02T15:04:05Z07:00")}
}

type mixtapeInput struct {
	Name        string              `json:"name"`
	Description string              `json:"description"`
	Parts       []store.MixtapePart `json:"parts"`
}

func (s *Server) listMixtapes(w http.ResponseWriter, r *http.Request) {
	ms, err := s.opts.Store.Mixtapes().List(r.Context())
	if err != nil {
		s.fail(w, err)
		return
	}
	out := make([]mixtapeDTO, len(ms))
	for i, m := range ms {
		out[i] = toMixtapeDTO(m)
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": out})
}

func (s *Server) createMixtape(w http.ResponseWriter, r *http.Request) {
	var in mixtapeInput
	if err := decodeJSONLimit(r, &in, 8<<20); err != nil {
		s.fail(w, err)
		return
	}
	m, err := s.opts.Store.Mixtapes().Create(r.Context(), store.Mixtape{Name: in.Name, Description: in.Description, Parts: in.Parts})
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, toMixtapeDTO(m))
}

func (s *Server) getMixtape(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	m, err := s.opts.Store.Mixtapes().Get(r.Context(), id)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toMixtapeDTO(m))
}

func (s *Server) updateMixtape(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	var in mixtapeInput
	if err := decodeJSONLimit(r, &in, 8<<20); err != nil {
		s.fail(w, err)
		return
	}
	m, err := s.opts.Store.Mixtapes().Update(r.Context(), store.Mixtape{ID: id, Name: in.Name, Description: in.Description, Parts: in.Parts})
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toMixtapeDTO(m))
}

// addMixtapeParts appends parts to an existing mixtape.
func (s *Server) addMixtapeParts(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	var in struct {
		Parts []store.MixtapePart `json:"parts"`
	}
	if err := decodeJSONLimit(r, &in, 8<<20); err != nil {
		s.fail(w, err)
		return
	}
	m, err := s.opts.Store.Mixtapes().Get(r.Context(), id)
	if err != nil {
		s.fail(w, err)
		return
	}
	m.Parts = append(m.Parts, in.Parts...)
	if m, err = s.opts.Store.Mixtapes().Update(r.Context(), m); err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toMixtapeDTO(m))
}

func (s *Server) deleteMixtape(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	if err := s.opts.Store.Mixtapes().Delete(r.Context(), id); err != nil {
		s.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// countParts previews how many messages a selection holds before saving it.
func (s *Server) countParts(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Parts []store.MixtapePart `json:"parts"`
	}
	if err := decodeJSONLimit(r, &in, 8<<20); err != nil {
		s.fail(w, err)
		return
	}
	n, err := s.opts.Store.Mixtapes().Count(r.Context(), in.Parts)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int64{"count": n})
}

// mixtapeMessages pages through the merged messages. cursor = "ts:tape:seq".
func (s *Server) mixtapeMessages(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	q := r.URL.Query()
	var after *store.MixtapeCursor
	if c := q.Get("cursor"); c != "" {
		var cur store.MixtapeCursor
		if _, err := fmt.Sscanf(c, "%d:%d:%d", &cur.TimestampMs, &cur.TapeID, &cur.Seq); err != nil {
			s.fail(w, &store.ValidationError{Field: "cursor", Message: "invalid"})
			return
		}
		after = &cur
	}
	limit := limitParam(q, 100, 1000)
	ms, err := s.opts.Store.Mixtapes().Messages(r.Context(), id, after, limit)
	if err != nil {
		s.fail(w, err)
		return
	}
	items := make([]messagePreviewDTO, len(ms))
	for i, m := range ms {
		items[i] = toPreview(m)
	}
	resp := map[string]any{"items": items}
	if len(ms) == limit {
		l := ms[len(ms)-1]
		resp["next_cursor"] = fmt.Sprintf("%d:%d:%d", l.TimestampMs, l.TapeID, l.Seq)
	}
	writeJSON(w, http.StatusOK, resp)
}
