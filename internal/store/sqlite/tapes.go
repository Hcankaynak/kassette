package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"kassette/internal/store"
)

type tapeRepo struct{ db *DB }

func (db *DB) Tapes() store.TapeRepo { return tapeRepo{db} }

const tapeCols = `id, name, description, status, kind, COALESCE(source_conn_id,0), COALESCE(source_conn_name,''),
	COALESCE(parent_tape_id,0), COALESCE(ts_min_ms,0), COALESCE(ts_max_ms,0), record_count, size_bytes, tags, created_at`

func scanTape(s rowScanner) (store.Tape, error) {
	var (
		t       store.Tape
		status  string
		kind    string
		tags    string
		created int64
	)
	err := s.Scan(&t.ID, &t.Name, &t.Description, &status, &kind, &t.SourceConnID, &t.SourceConnName,
		&t.ParentTapeID, &t.TsMinMs, &t.TsMaxMs, &t.RecordCount, &t.SizeBytes, &tags, &created)
	if err != nil {
		return t, err
	}
	t.Status, t.Kind = store.TapeStatus(status), store.TapeKind(kind)
	t.CreatedAt = time.UnixMilli(created).UTC()
	if err := json.Unmarshal([]byte(tags), &t.Tags); err != nil || t.Tags == nil {
		t.Tags = []string{}
	}
	t.Topics = []store.TapeTopic{}
	return t, nil
}

func (r tapeRepo) loadTopics(ctx context.Context, tapes []store.Tape) error {
	if len(tapes) == 0 {
		return nil
	}
	idx := map[int64]int{}
	args := make([]any, len(tapes))
	ph := make([]string, len(tapes))
	for i, t := range tapes {
		idx[t.ID] = i
		args[i], ph[i] = t.ID, "?"
	}
	rows, err := r.db.r.QueryContext(ctx, `SELECT tape_id, topic, partitions, record_count, size_bytes
		FROM tape_topics WHERE tape_id IN (`+strings.Join(ph, ",")+`) ORDER BY topic`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var tt store.TapeTopic
		if err := rows.Scan(&id, &tt.Topic, &tt.Partitions, &tt.RecordCount, &tt.SizeBytes); err != nil {
			return err
		}
		i := idx[id]
		tapes[i].Topics = append(tapes[i].Topics, tt)
	}
	return rows.Err()
}

func (r tapeRepo) Create(ctx context.Context, t store.Tape) (store.Tape, error) {
	t.Normalize()
	if err := t.Validate(); err != nil {
		return t, err
	}
	tags, _ := json.Marshal(t.Tags)
	now := time.Now().UTC().Truncate(time.Millisecond)
	var connID, parentID any
	if t.SourceConnID > 0 {
		connID = t.SourceConnID
	}
	if t.ParentTapeID > 0 {
		parentID = t.ParentTapeID
	}
	res, err := r.db.w.ExecContext(ctx, `INSERT INTO tapes
		(name, description, status, kind, source_conn_id, source_conn_name, parent_tape_id, tags, created_at)
		VALUES (?,?,?,?,?,?,?,?,?)`,
		t.Name, t.Description, string(t.Status), string(t.Kind), connID, nullStr(t.SourceConnName), parentID, string(tags), now.UnixMilli())
	if err != nil {
		return t, err
	}
	t.ID, _ = res.LastInsertId()
	t.CreatedAt = now
	if t.Topics == nil {
		t.Topics = []store.TapeTopic{}
	}
	return t, nil
}

func (r tapeRepo) Get(ctx context.Context, id int64) (store.Tape, error) {
	t, err := scanTape(r.db.r.QueryRowContext(ctx, `SELECT `+tapeCols+` FROM tapes WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return t, fmt.Errorf("tape %d: %w", id, store.ErrNotFound)
	}
	if err != nil {
		return t, err
	}
	ts := []store.Tape{t}
	err = r.loadTopics(ctx, ts)
	return ts[0], err
}

func (r tapeRepo) List(ctx context.Context, f store.TapeFilter) ([]store.Tape, error) {
	q := `SELECT ` + tapeCols + ` FROM tapes WHERE 1=1`
	var args []any
	if f.Query != "" {
		q += ` AND (name LIKE ? ESCAPE '\' OR description LIKE ? ESCAPE '\')`
		like := "%" + likeEscape(f.Query) + "%"
		args = append(args, like, like)
	}
	if f.Tag != "" {
		q += ` AND EXISTS (SELECT 1 FROM json_each(tapes.tags) WHERE value = ?)`
		args = append(args, f.Tag)
	}
	q += ` ORDER BY created_at DESC, id DESC`
	rows, err := r.db.r.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []store.Tape{}
	for rows.Next() {
		t, err := scanTape(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, r.loadTopics(ctx, out)
}

func likeEscape(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}

func (r tapeRepo) Delete(ctx context.Context, id int64) error {
	res, err := r.db.w.ExecContext(ctx, `DELETE FROM tapes WHERE id = ?`, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("tape %d: %w", id, store.ErrNotFound)
	}
	return nil
}

func (r tapeRepo) MarkInterrupted(ctx context.Context) (int64, error) {
	res, err := r.db.w.ExecContext(ctx, `UPDATE tapes SET status = 'incomplete' WHERE status IN ('recording','importing')`)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (r tapeRepo) Messages(ctx context.Context, tapeID int64, q store.MessageQuery) ([]store.Message, error) {
	if q.Limit <= 0 || q.Limit > 10000 {
		q.Limit = 1000
	}
	rows, err := r.db.r.QueryContext(ctx, `SELECT seq, topic, partition, "offset", timestamp_ms, key, value, headers
		FROM messages WHERE tape_id = ? AND seq > ? ORDER BY seq LIMIT ?`, tapeID, q.AfterSeq, q.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []store.Message{}
	for rows.Next() {
		m := store.Message{TapeID: tapeID}
		var hdr []byte
		if err := rows.Scan(&m.Seq, &m.Topic, &m.Partition, &m.Offset, &m.TimestampMs, &m.Key, &m.Value, &hdr); err != nil {
			return nil, err
		}
		if m.Headers, err = store.DecodeHeaders(hdr); err != nil {
			return nil, fmt.Errorf("message %d/%d: %w", tapeID, m.Seq, err)
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// ---------------------------------------------------------------- writer

type tapeWriter struct {
	db     *DB
	tapeID int64

	mu      sync.Mutex
	nextSeq int64
	count   int64
	size    int64
	tsMin   int64
	tsMax   int64
	topics  map[string]*store.TapeTopic
	closed  bool
}

func (r tapeRepo) NewWriter(ctx context.Context, tapeID int64, topics []store.TapeTopic) (store.MessageWriter, error) {
	t, err := r.Get(ctx, tapeID)
	if err != nil {
		return nil, err
	}
	w := &tapeWriter{db: r.db, tapeID: tapeID, count: t.RecordCount, size: t.SizeBytes,
		tsMin: t.TsMinMs, tsMax: t.TsMaxMs, topics: map[string]*store.TapeTopic{}}
	if err := r.db.r.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq)+1, 0) FROM messages WHERE tape_id = ?`, tapeID).Scan(&w.nextSeq); err != nil {
		return nil, err
	}
	for _, tt := range t.Topics {
		c := tt
		w.topics[tt.Topic] = &c
	}
	for _, tt := range topics {
		if cur, ok := w.topics[tt.Topic]; ok {
			cur.Partitions = tt.Partitions
		} else {
			c := tt
			w.topics[tt.Topic] = &c
		}
	}
	// Persist the topic list up front so a running recording shows its topics.
	tx, err := r.db.w.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err := w.saveTopics(ctx, tx); err != nil {
		return nil, err
	}
	return w, tx.Commit()
}

func (w *tapeWriter) saveTopics(ctx context.Context, tx *sql.Tx) error {
	names := make([]string, 0, len(w.topics))
	for n := range w.topics {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		tt := w.topics[n]
		if _, err := tx.ExecContext(ctx, `INSERT INTO tape_topics(tape_id, topic, partitions, record_count, size_bytes)
			VALUES (?,?,?,?,?) ON CONFLICT(tape_id, topic) DO UPDATE SET
			partitions=excluded.partitions, record_count=excluded.record_count, size_bytes=excluded.size_bytes`,
			w.tapeID, tt.Topic, tt.Partitions, tt.RecordCount, tt.SizeBytes); err != nil {
			return err
		}
	}
	return nil
}

func (w *tapeWriter) Append(ctx context.Context, msgs []store.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errors.New("tape writer is closed")
	}
	tx, err := w.db.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO messages
		(tape_id, seq, topic, partition, "offset", timestamp_ms, key, value, headers) VALUES (?,?,?,?,?,?,?,?,?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	seq, count, size, tsMin, tsMax := w.nextSeq, w.count, w.size, w.tsMin, w.tsMax
	delta := map[string][2]int64{}
	for i := range msgs {
		m := &msgs[i]
		if _, err := stmt.ExecContext(ctx, w.tapeID, seq, m.Topic, m.Partition, m.Offset, m.TimestampMs,
			blobOrNull(m.Key), blobOrNull(m.Value), store.EncodeHeaders(m.Headers)); err != nil {
			return fmt.Errorf("insert message: %w", err)
		}
		m.TapeID, m.Seq = w.tapeID, seq
		seq++
		sz := m.Size()
		count++
		size += sz
		if count == 1 || m.TimestampMs < tsMin {
			tsMin = m.TimestampMs
		}
		if count == 1 || m.TimestampMs > tsMax {
			tsMax = m.TimestampMs
		}
		d := delta[m.Topic]
		delta[m.Topic] = [2]int64{d[0] + 1, d[1] + sz}
	}
	// Apply per-topic deltas to a copy, commit, then publish to w.
	newTopics := make(map[string]*store.TapeTopic, len(w.topics))
	for k, v := range w.topics {
		c := *v
		newTopics[k] = &c
	}
	for topic, d := range delta {
		tt, ok := newTopics[topic]
		if !ok {
			tt = &store.TapeTopic{Topic: topic}
			newTopics[topic] = tt
		}
		tt.RecordCount += d[0]
		tt.SizeBytes += d[1]
	}
	old := w.topics
	w.topics = newTopics
	if err := w.saveTopics(ctx, tx); err != nil {
		w.topics = old
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tapes SET record_count=?, size_bytes=?, ts_min_ms=?, ts_max_ms=? WHERE id=?`,
		count, size, tsMin, tsMax, w.tapeID); err != nil {
		w.topics = old
		return err
	}
	if err := tx.Commit(); err != nil {
		w.topics = old
		return err
	}
	w.nextSeq, w.count, w.size, w.tsMin, w.tsMax = seq, count, size, tsMin, tsMax
	return nil
}

// blobOrNull keeps the null/empty distinction: nil → NULL, empty → zero-length blob.
func blobOrNull(b []byte) any {
	if b == nil {
		return nil
	}
	if len(b) == 0 {
		return []byte{}
	}
	return b
}

func (w *tapeWriter) Close(ctx context.Context, status store.TapeStatus) (store.Tape, error) {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
	if _, err := w.db.w.ExecContext(ctx, `UPDATE tapes SET status=? WHERE id=?`, string(status), w.tapeID); err != nil {
		return store.Tape{}, err
	}
	return tapeRepo{w.db}.Get(ctx, w.tapeID)
}
