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

type connRepo struct{ db *DB }

const connCols = `id, name, environment, bootstrap, security, tls_enabled, tls_skip_verify,
	COALESCE(ca_cert,''), COALESCE(sasl_username,''), COALESCE(schema_registry_url,''),
	secrets_enc, COALESCE(secrets_key_id,''), created_at, updated_at`

type rowScanner interface{ Scan(dest ...any) error }

func (r connRepo) scan(s rowScanner) (store.Connection, error) {
	var (
		c                store.Connection
		env, boot, sec   string
		tlsOn, skip      int
		enc              []byte
		keyID            string
		created, updated int64
	)
	err := s.Scan(&c.ID, &c.Name, &env, &boot, &sec, &tlsOn, &skip, &c.CACert, &c.SASLUsername,
		&c.SchemaRegistryURL, &enc, &keyID, &created, &updated)
	if err != nil {
		return c, err
	}
	c.Environment = store.Environment(env)
	c.Security = store.SecurityProtocol(sec)
	c.BootstrapServers = strings.Split(boot, ",")
	c.TLS, c.TLSSkipVerify = tlsOn != 0, skip != 0
	c.CreatedAt, c.UpdatedAt = time.UnixMilli(created).UTC(), time.UnixMilli(updated).UTC()
	if len(enc) > 0 {
		pt, err := r.db.cipher.Decrypt(keyID, enc)
		if err != nil {
			return c, fmt.Errorf("connection %q: %w", c.Name, err)
		}
		if err := json.Unmarshal(pt, &c.Secrets); err != nil {
			return c, fmt.Errorf("connection %q: decode secrets: %w", c.Name, err)
		}
	}
	return c, nil
}

func (r connRepo) List(ctx context.Context) ([]store.Connection, error) {
	rows, err := r.db.r.QueryContext(ctx, `SELECT `+connCols+` FROM connections ORDER BY name COLLATE NOCASE`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []store.Connection{}
	for rows.Next() {
		c, err := r.scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (r connRepo) Get(ctx context.Context, id int64) (store.Connection, error) {
	c, err := r.scan(r.db.r.QueryRowContext(ctx, `SELECT `+connCols+` FROM connections WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return c, fmt.Errorf("connection %d: %w", id, store.ErrNotFound)
	}
	return c, err
}

func (r connRepo) encryptSecrets(s store.ConnectionSecrets) ([]byte, any, error) {
	if s.IsZero() {
		return nil, nil, nil
	}
	b, err := json.Marshal(s)
	if err != nil {
		return nil, nil, err
	}
	enc, err := r.db.cipher.Encrypt(b)
	if err != nil {
		return nil, nil, err
	}
	return enc, r.db.cipher.KeyID(), nil
}

func nullStr(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (r connRepo) Create(ctx context.Context, c store.Connection) (store.Connection, error) {
	c.Normalize()
	if err := c.Validate(); err != nil {
		return c, err
	}
	enc, keyID, err := r.encryptSecrets(c.Secrets)
	if err != nil {
		return c, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	res, err := r.db.w.ExecContext(ctx, `INSERT INTO connections
		(name, environment, bootstrap, security, tls_enabled, tls_skip_verify, ca_cert, sasl_username,
		 schema_registry_url, secrets_enc, secrets_key_id, created_at, updated_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		c.Name, string(c.Environment), strings.Join(c.BootstrapServers, ","), string(c.Security),
		b2i(c.TLS), b2i(c.TLSSkipVerify), nullStr(c.CACert), nullStr(c.SASLUsername),
		nullStr(c.SchemaRegistryURL), enc, keyID, now.UnixMilli(), now.UnixMilli())
	if isUniqueViolation(err) {
		return c, fmt.Errorf("a connection named %q already exists: %w", c.Name, store.ErrConflict)
	}
	if err != nil {
		return c, err
	}
	c.ID, _ = res.LastInsertId()
	c.CreatedAt, c.UpdatedAt = now, now
	return c, nil
}

func (r connRepo) Update(ctx context.Context, c store.Connection) (store.Connection, error) {
	c.Normalize()
	if err := c.Validate(); err != nil {
		return c, err
	}
	enc, keyID, err := r.encryptSecrets(c.Secrets)
	if err != nil {
		return c, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	res, err := r.db.w.ExecContext(ctx, `UPDATE connections SET
		name=?, environment=?, bootstrap=?, security=?, tls_enabled=?, tls_skip_verify=?, ca_cert=?,
		sasl_username=?, schema_registry_url=?, secrets_enc=?, secrets_key_id=?, updated_at=?
		WHERE id=?`,
		c.Name, string(c.Environment), strings.Join(c.BootstrapServers, ","), string(c.Security),
		b2i(c.TLS), b2i(c.TLSSkipVerify), nullStr(c.CACert), nullStr(c.SASLUsername),
		nullStr(c.SchemaRegistryURL), enc, keyID, now.UnixMilli(), c.ID)
	if isUniqueViolation(err) {
		return c, fmt.Errorf("a connection named %q already exists: %w", c.Name, store.ErrConflict)
	}
	if err != nil {
		return c, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return c, fmt.Errorf("connection %d: %w", c.ID, store.ErrNotFound)
	}
	return r.Get(ctx, c.ID)
}

func (r connRepo) Delete(ctx context.Context, id int64) error {
	res, err := r.db.w.ExecContext(ctx, `DELETE FROM connections WHERE id = ?`, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("connection %d: %w", id, store.ErrNotFound)
	}
	return nil
}
