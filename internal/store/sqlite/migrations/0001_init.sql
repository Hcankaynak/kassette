-- 0001: initial schema (see docs/design.md §2)

CREATE TABLE connections (
  id               INTEGER PRIMARY KEY,
  name             TEXT NOT NULL UNIQUE,
  environment      TEXT NOT NULL CHECK (environment IN ('local','test','staging','prod')),
  bootstrap        TEXT NOT NULL,              -- comma-separated
  security         TEXT NOT NULL CHECK (security IN ('PLAINTEXT','SSL','SASL_PLAIN','SASL_SCRAM_256','SASL_SCRAM_512')),
  tls_enabled      INTEGER NOT NULL DEFAULT 0,
  tls_skip_verify  INTEGER NOT NULL DEFAULT 0,
  ca_cert          TEXT,                       -- PEM, not secret
  sasl_username    TEXT,
  schema_registry_url TEXT,
  secrets_enc      BLOB,                       -- AES-GCM(JSON{sasl_password, sr_password, client_key...})
  secrets_key_id   TEXT,                       -- for key rotation
  created_at       INTEGER NOT NULL,
  updated_at       INTEGER NOT NULL
);

CREATE TABLE tapes (
  id               INTEGER PRIMARY KEY,
  name             TEXT NOT NULL,
  description      TEXT NOT NULL DEFAULT '',
  status           TEXT NOT NULL CHECK (status IN ('recording','complete','incomplete','importing')),
  source_conn_id   INTEGER REFERENCES connections(id) ON DELETE SET NULL,
  source_conn_name TEXT,                       -- snapshot, survives connection deletion
  parent_tape_id   INTEGER REFERENCES tapes(id) ON DELETE SET NULL, -- duplicates / edit tapes
  kind             TEXT NOT NULL DEFAULT 'recorded' CHECK (kind IN ('recorded','imported','edited','duplicate')),
  ts_min_ms        INTEGER,
  ts_max_ms        INTEGER,
  record_count     INTEGER NOT NULL DEFAULT 0,
  size_bytes       INTEGER NOT NULL DEFAULT 0, -- sum of key+value+headers
  tags             TEXT NOT NULL DEFAULT '[]', -- JSON array
  created_at       INTEGER NOT NULL
);

CREATE TABLE tape_topics (                     -- per-topic stats; partition count drives "keep partition" checks
  tape_id          INTEGER NOT NULL REFERENCES tapes(id) ON DELETE CASCADE,
  topic            TEXT NOT NULL,
  partitions       INTEGER NOT NULL,           -- source partition count at record time
  record_count     INTEGER NOT NULL DEFAULT 0,
  size_bytes       INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (tape_id, topic)
);

CREATE TABLE messages (
  id               INTEGER PRIMARY KEY,        -- rowid; blobs stay out of the index b-tree
  tape_id          INTEGER NOT NULL REFERENCES tapes(id) ON DELETE CASCADE,
  seq              INTEGER NOT NULL,           -- 0..n-1, insertion order within the tape
  topic            TEXT NOT NULL,
  partition        INTEGER NOT NULL,
  "offset"         INTEGER NOT NULL,
  timestamp_ms     INTEGER NOT NULL,
  key              BLOB,                       -- NULL = null key (distinct from empty)
  value            BLOB,                       -- NULL = tombstone
  headers          BLOB                        -- compact binary: varint count, (varint len,key,varint len,value)*
);
CREATE UNIQUE INDEX messages_tape_seq   ON messages(tape_id, seq);
CREATE INDEX        messages_tape_topic ON messages(tape_id, topic, partition, seq);
CREATE INDEX        messages_tape_ts    ON messages(tape_id, timestamp_ms, seq);

CREATE TABLE mixtapes (
  id               INTEGER PRIMARY KEY,
  name             TEXT NOT NULL UNIQUE,
  description      TEXT NOT NULL DEFAULT '',
  definition       TEXT NOT NULL,              -- JSON, see below
  record_count     INTEGER,                    -- cached at save time
  created_at       INTEGER NOT NULL,
  updated_at       INTEGER NOT NULL
);
-- definition:
-- {"parts":[
--   {"tape_id":1, "filter":{"topics":["a"],"key":"abc*","from_ms":..,"to_ms":..,"value_match":{"text":"..."}|{"jsonpath":"$.x","eq":"..."}}},
--   {"tape_id":2, "seqs":[[0,99],[250,250]]}          -- explicit selections as seq ranges
-- ]}
-- Deleting a tape referenced by a mixtape is blocked (409) unless forced.

CREATE TABLE mutation_profiles (
  id               INTEGER PRIMARY KEY,
  name             TEXT NOT NULL UNIQUE,
  description      TEXT NOT NULL DEFAULT '',
  rules            TEXT NOT NULL,              -- JSON, versioned: {"version":1,"value":[...],"key":{...},"headers":[...]}
  created_at       INTEGER NOT NULL,
  updated_at       INTEGER NOT NULL
);

CREATE TABLE jobs (
  id               INTEGER PRIMARY KEY,
  type             TEXT NOT NULL CHECK (type IN ('record','play','perf','export','import')),
  status           TEXT NOT NULL CHECK (status IN ('pending','running','stopping','succeeded','failed','cancelled','interrupted')),
  params           TEXT NOT NULL,              -- JSON request as submitted
  connection_id    INTEGER,                    -- target (play/perf) or source (record)
  tape_id          INTEGER,                    -- produced (record/import) or consumed tape
  mixtape_id       INTEGER,
  created_by       TEXT NOT NULL,
  error            TEXT,
  summary          TEXT,                       -- JSON final report
  created_at       INTEGER NOT NULL,
  started_at       INTEGER,
  finished_at      INTEGER
);
CREATE INDEX jobs_status ON jobs(status);
CREATE INDEX jobs_created ON jobs(created_at DESC);

CREATE TABLE job_metrics (                     -- one row per second per job
  job_id           INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  t                INTEGER NOT NULL,           -- unix seconds
  sample           TEXT NOT NULL,              -- JSON: sent, bytes, errors, ack p50/p95/p99, e2e p.., lag{group:n}, per-topic counts
  PRIMARY KEY (job_id, t)
) WITHOUT ROWID;

CREATE TABLE audit_log (
  id               INTEGER PRIMARY KEY,
  at               INTEGER NOT NULL,
  actor            TEXT NOT NULL,
  action           TEXT NOT NULL,              -- job.start, job.cancel, jobs.stop_all, connection.create, tape.delete, settings.update, auth.login ...
  connection_id    INTEGER,
  connection_name  TEXT,
  environment      TEXT,
  job_id           INTEGER,
  details          TEXT                        -- JSON
);
CREATE INDEX audit_at ON audit_log(at DESC);

CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);   -- allow_prod_play, memory_budget_mb, defaults...

CREATE TABLE sessions (                        -- survive restarts; token stored hashed
  token_hash       BLOB PRIMARY KEY,
  subject          TEXT NOT NULL,              -- username (OIDC subject later)
  provider         TEXT NOT NULL DEFAULT 'basic',
  created_at       INTEGER NOT NULL,
  expires_at       INTEGER NOT NULL
);

