package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"kassette/internal/store"
)

type jobRepo struct{ db *DB }

func (db *DB) Jobs() store.JobRepo { return jobRepo{db} }

const jobCols = `id, type, status, params, COALESCE(connection_id,0), COALESCE(tape_id,0), COALESCE(mixtape_id,0),
	created_by, COALESCE(error,''), summary, created_at, started_at, finished_at`

func scanJob(s rowScanner) (store.Job, error) {
	var (
		j                   store.Job
		typ, status, params string
		summary             sql.NullString
		created             int64
		started, finished   sql.NullInt64
	)
	err := s.Scan(&j.ID, &typ, &status, &params, &j.ConnectionID, &j.TapeID, &j.MixtapeID,
		&j.CreatedBy, &j.Error, &summary, &created, &started, &finished)
	if err != nil {
		return j, err
	}
	j.Type, j.Status, j.Params = store.JobType(typ), store.JobStatus(status), json.RawMessage(params)
	if summary.Valid && summary.String != "" {
		j.Summary = json.RawMessage(summary.String)
	}
	j.CreatedAt = time.UnixMilli(created).UTC()
	if started.Valid {
		t := time.UnixMilli(started.Int64).UTC()
		j.StartedAt = &t
	}
	if finished.Valid {
		t := time.UnixMilli(finished.Int64).UTC()
		j.FinishedAt = &t
	}
	return j, nil
}

func nullID(id int64) any {
	if id <= 0 {
		return nil
	}
	return id
}

func (r jobRepo) Create(ctx context.Context, j store.Job) (store.Job, error) {
	if j.Status == "" {
		j.Status = store.JobPending
	}
	if len(j.Params) == 0 {
		j.Params = json.RawMessage("{}")
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	res, err := r.db.w.ExecContext(ctx, `INSERT INTO jobs
		(type, status, params, connection_id, tape_id, mixtape_id, created_by, created_at)
		VALUES (?,?,?,?,?,?,?,?)`,
		string(j.Type), string(j.Status), string(j.Params), nullID(j.ConnectionID), nullID(j.TapeID),
		nullID(j.MixtapeID), j.CreatedBy, now.UnixMilli())
	if err != nil {
		return j, err
	}
	j.ID, _ = res.LastInsertId()
	j.CreatedAt = now
	return j, nil
}

func (r jobRepo) Get(ctx context.Context, id int64) (store.Job, error) {
	j, err := scanJob(r.db.r.QueryRowContext(ctx, `SELECT `+jobCols+` FROM jobs WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return j, fmt.Errorf("job %d: %w", id, store.ErrNotFound)
	}
	return j, err
}

func (r jobRepo) List(ctx context.Context, f store.JobFilter) ([]store.Job, error) {
	q := `SELECT ` + jobCols + ` FROM jobs WHERE 1=1`
	var args []any
	if f.Type != "" {
		q += ` AND type = ?`
		args = append(args, string(f.Type))
	}
	if f.Status != "" {
		q += ` AND status = ?`
		args = append(args, string(f.Status))
	}
	if f.Before > 0 {
		q += ` AND id < ?`
		args = append(args, f.Before)
	}
	if f.Limit <= 0 || f.Limit > 500 {
		f.Limit = 100
	}
	q += ` ORDER BY id DESC LIMIT ?`
	args = append(args, f.Limit)
	rows, err := r.db.r.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []store.Job{}
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

func (r jobRepo) Update(ctx context.Context, id int64, u store.JobUpdate) (store.Job, error) {
	var sets []string
	var args []any
	if u.Status != nil {
		sets, args = append(sets, "status=?"), append(args, string(*u.Status))
	}
	if u.TapeID != nil {
		sets, args = append(sets, "tape_id=?"), append(args, nullID(*u.TapeID))
	}
	if u.Error != nil {
		sets, args = append(sets, "error=?"), append(args, nullStr(*u.Error))
	}
	if u.Summary != nil {
		sets, args = append(sets, "summary=?"), append(args, string(u.Summary))
	}
	if u.StartedAt != nil {
		sets, args = append(sets, "started_at=?"), append(args, u.StartedAt.UnixMilli())
	}
	if u.FinishedAt != nil {
		sets, args = append(sets, "finished_at=?"), append(args, u.FinishedAt.UnixMilli())
	}
	if len(sets) > 0 {
		args = append(args, id)
		res, err := r.db.w.ExecContext(ctx, `UPDATE jobs SET `+strings.Join(sets, ", ")+` WHERE id = ?`, args...)
		if err != nil {
			return store.Job{}, err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return store.Job{}, fmt.Errorf("job %d: %w", id, store.ErrNotFound)
		}
	}
	return r.Get(ctx, id)
}

func (r jobRepo) AddMetric(ctx context.Context, jobID int64, s store.MetricSample) error {
	_, err := r.db.w.ExecContext(ctx, `INSERT INTO job_metrics(job_id, t, sample) VALUES (?,?,?)
		ON CONFLICT(job_id, t) DO UPDATE SET sample = excluded.sample`, jobID, s.T, string(s.Sample))
	return err
}

func (r jobRepo) Metrics(ctx context.Context, jobID int64, sinceT int64) ([]store.MetricSample, error) {
	rows, err := r.db.r.QueryContext(ctx, `SELECT t, sample FROM job_metrics WHERE job_id = ? AND t > ? ORDER BY t`, jobID, sinceT)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []store.MetricSample{}
	for rows.Next() {
		var s store.MetricSample
		var b string
		if err := rows.Scan(&s.T, &b); err != nil {
			return nil, err
		}
		s.Sample = json.RawMessage(b)
		out = append(out, s)
	}
	return out, rows.Err()
}

func (r jobRepo) MarkInterrupted(ctx context.Context) (int64, error) {
	res, err := r.db.w.ExecContext(ctx, `UPDATE jobs SET status='interrupted', finished_at=?,
		error=COALESCE(error, 'process stopped while the job was running')
		WHERE status IN ('pending','running','stopping')`, time.Now().UnixMilli())
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
