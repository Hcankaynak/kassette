package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"kassette/internal/store"
)

// mixtapeDef is the stored JSON definition.
type mixtapeDef struct {
	Parts []store.MixtapePart `json:"parts"`
}

type mixtapeRepo struct{ db *DB }

func (db *DB) Mixtapes() store.MixtapeRepo { return mixtapeRepo{db} }

const mixCols = `id, name, description, definition, COALESCE(record_count, -1), created_at, updated_at`

func scanMixtape(s rowScanner) (store.Mixtape, error) {
	var (
		m                store.Mixtape
		def              string
		created, updated int64
	)
	if err := s.Scan(&m.ID, &m.Name, &m.Description, &def, &m.RecordCount, &created, &updated); err != nil {
		return m, err
	}
	var d mixtapeDef
	if err := json.Unmarshal([]byte(def), &d); err != nil {
		return m, fmt.Errorf("mixtape %d: bad definition: %w", m.ID, err)
	}
	m.Parts = d.Parts
	if m.Parts == nil {
		m.Parts = []store.MixtapePart{}
	}
	m.CreatedAt, m.UpdatedAt = time.UnixMilli(created).UTC(), time.UnixMilli(updated).UTC()
	return m, nil
}

type querier interface {
	QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error)
}

func listMixtapes(ctx context.Context, q querier) ([]store.Mixtape, error) {
	rows, err := q.QueryContext(ctx, `SELECT `+mixCols+` FROM mixtapes ORDER BY updated_at DESC, id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []store.Mixtape{}
	for rows.Next() {
		m, err := scanMixtape(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// mixtapesUsing returns mixtapes with a part on tapeID.
func mixtapesUsing(ctx context.Context, q querier, tapeID int64) ([]store.Mixtape, error) {
	all, err := listMixtapes(ctx, q)
	if err != nil {
		return nil, err
	}
	var out []store.Mixtape
	for _, m := range all {
		for _, p := range m.Parts {
			if p.TapeID == tapeID {
				out = append(out, m)
				break
			}
		}
	}
	return out, nil
}

func (r mixtapeRepo) List(ctx context.Context) ([]store.Mixtape, error) {
	ms, err := listMixtapes(ctx, r.db.r)
	if err != nil {
		return nil, err
	}
	for i := range ms {
		if ms[i].RecordCount < 0 { // invalidated (a tape was deleted): recount lazily
			if n, err := r.Count(ctx, ms[i].Parts); err == nil {
				ms[i].RecordCount = n
				_, _ = r.db.w.ExecContext(ctx, `UPDATE mixtapes SET record_count = ? WHERE id = ?`, n, ms[i].ID)
			}
		}
	}
	return ms, nil
}

func (r mixtapeRepo) Get(ctx context.Context, id int64) (store.Mixtape, error) {
	m, err := scanMixtape(r.db.r.QueryRowContext(ctx, `SELECT `+mixCols+` FROM mixtapes WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return m, fmt.Errorf("mixtape %d: %w", id, store.ErrNotFound)
	}
	if err == nil && m.RecordCount < 0 {
		m.RecordCount, _ = r.Count(ctx, m.Parts)
	}
	return m, err
}

func (r mixtapeRepo) check(ctx context.Context, m *store.Mixtape) error {
	if err := m.Validate(); err != nil {
		return err
	}
	for _, p := range m.Parts {
		var n int
		if err := r.db.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM tapes WHERE id = ?`, p.TapeID).Scan(&n); err != nil {
			return err
		}
		if n == 0 {
			return &store.ValidationError{Field: "parts.tape_id", Message: fmt.Sprintf("tape %d does not exist", p.TapeID)}
		}
	}
	n, err := r.Count(ctx, m.Parts)
	if err != nil {
		return err
	}
	m.RecordCount = n
	return nil
}

func (r mixtapeRepo) Create(ctx context.Context, m store.Mixtape) (store.Mixtape, error) {
	if err := r.check(ctx, &m); err != nil {
		return m, err
	}
	def, _ := json.Marshal(mixtapeDef{Parts: m.Parts})
	now := time.Now().UTC().Truncate(time.Millisecond)
	res, err := r.db.w.ExecContext(ctx, `INSERT INTO mixtapes (name, description, definition, record_count, created_at, updated_at)
		VALUES (?,?,?,?,?,?)`, m.Name, m.Description, string(def), m.RecordCount, now.UnixMilli(), now.UnixMilli())
	if isUniqueViolation(err) {
		return m, fmt.Errorf("a mixtape named %q already exists: %w", m.Name, store.ErrConflict)
	}
	if err != nil {
		return m, err
	}
	m.ID, _ = res.LastInsertId()
	m.CreatedAt, m.UpdatedAt = now, now
	return m, nil
}

func (r mixtapeRepo) Update(ctx context.Context, m store.Mixtape) (store.Mixtape, error) {
	if err := r.check(ctx, &m); err != nil {
		return m, err
	}
	def, _ := json.Marshal(mixtapeDef{Parts: m.Parts})
	res, err := r.db.w.ExecContext(ctx, `UPDATE mixtapes SET name=?, description=?, definition=?, record_count=?, updated_at=? WHERE id=?`,
		m.Name, m.Description, string(def), m.RecordCount, time.Now().UnixMilli(), m.ID)
	if isUniqueViolation(err) {
		return m, fmt.Errorf("a mixtape named %q already exists: %w", m.Name, store.ErrConflict)
	}
	if err != nil {
		return m, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return m, fmt.Errorf("mixtape %d: %w", m.ID, store.ErrNotFound)
	}
	return r.Get(ctx, m.ID)
}

func (r mixtapeRepo) Delete(ctx context.Context, id int64) error {
	res, err := r.db.w.ExecContext(ctx, `DELETE FROM mixtapes WHERE id = ?`, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("mixtape %d: %w", id, store.ErrNotFound)
	}
	return nil
}

func (r mixtapeRepo) Count(ctx context.Context, parts []store.MixtapePart) (int64, error) {
	if err := validateParts(parts); err != nil {
		return 0, err
	}
	cond, args := partsSQL(parts)
	var n int64
	err := r.db.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE `+cond, args...).Scan(&n)
	return n, err
}

func (r mixtapeRepo) Messages(ctx context.Context, id int64, after *store.MixtapeCursor, limit int) ([]store.Message, error) {
	m, err := r.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 10000 {
		limit = 1000
	}
	cond, args := partsSQL(m.Parts)
	q := `SELECT ` + msgCols + ` FROM messages WHERE ` + cond
	if after != nil {
		q += ` AND (timestamp_ms, tape_id, seq) > (?, ?, ?)`
		args = append(args, after.TimestampMs, after.TapeID, after.Seq)
	}
	q += ` ORDER BY timestamp_ms, tape_id, seq LIMIT ?`
	rows, err := r.db.r.QueryContext(ctx, q, append(args, limit)...)
	if err != nil {
		return nil, err
	}
	return scanMessages(rows)
}

func validateParts(parts []store.MixtapePart) error {
	for i := range parts {
		if err := parts[i].Filter.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func (r mixtapeRepo) Streams(ctx context.Context, parts []store.MixtapePart) ([]store.Stream, error) {
	if err := validateParts(parts); err != nil {
		return nil, err
	}
	cond, args := partsSQL(parts)
	rows, err := r.db.r.QueryContext(ctx, `SELECT tape_id, topic, partition, COUNT(*), MIN(timestamp_ms), MAX(timestamp_ms)
		FROM messages WHERE `+cond+` GROUP BY tape_id, topic, partition ORDER BY tape_id, topic, partition`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []store.Stream{}
	for rows.Next() {
		var s store.Stream
		if err := rows.Scan(&s.TapeID, &s.Topic, &s.Partition, &s.Count, &s.TsMinMs, &s.TsMaxMs); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (r mixtapeRepo) StreamMessages(ctx context.Context, parts []store.MixtapePart, k store.StreamKey, afterSeq int64, limit int) ([]store.Message, error) {
	if err := validateParts(parts); err != nil {
		return nil, err
	}
	var mine []store.MixtapePart
	for _, p := range parts {
		if p.TapeID == k.TapeID {
			mine = append(mine, p)
		}
	}
	if limit <= 0 || limit > 10000 {
		limit = 1000
	}
	cond, args := partsSQL(mine)
	// Served by messages_tape_topic (tape_id, topic, partition, seq).
	q := `SELECT ` + msgCols + ` FROM messages WHERE tape_id = ? AND topic = ? AND partition = ? AND seq > ? AND ` +
		cond + ` ORDER BY seq LIMIT ?`
	all := append([]any{k.TapeID, k.Topic, k.Partition, afterSeq}, args...)
	rows, err := r.db.r.QueryContext(ctx, q, append(all, limit)...)
	if err != nil {
		return nil, err
	}
	return scanMessages(rows)
}
