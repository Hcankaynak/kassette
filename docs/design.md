# Kassette — Design Proposal (Step 1)

Status: **draft, awaiting approval**. Covers package layout, SQLite schema, REST API,
UI screens and Helm values. Open questions are collected at the end.

---

## 0. Key invariants

- **Tapes are immutable** once a recording finishes. Rename, tags and description can
  change; messages cannot. That makes mixtape filters deterministic and keeps exports
  reproducible.
- **Payloads are opaque bytes.** Decoding is done only for display, filtering and
  mutation, through `codec.Decoder`.
- **The engine has no HTTP knowledge.** `api` and `cmd` are thin adapters over
  `engine` + `jobs`.
- **One writer.** A single process owns the SQLite file (StatefulSet with 1 replica).

---

## 1. Package layout

```
kassette/
├── cmd/
│   ├── kassette/            # main: subcommands serve | record | play | perf | export | import | version
│   └── datagen/             # sample traffic generator for docker-compose (dev only)
├── internal/
│   ├── config/              # env + optional YAML → Config struct; validation
│   ├── store/               # Store interface, domain types, filter types, errors
│   │   ├── sqlite/          # SQLite implementation (modernc.org/sqlite, WAL)
│   │   │   └── migrations/  # 0001_init.sql, ... (embed.FS, run at startup)
│   │   └── storetest/       # shared conformance test suite (reused by future Postgres impl)
│   ├── secrets/             # AES-256-GCM encryption of connection secrets
│   ├── kafkax/              # builds franz-go clients/kadm from a Connection (TLS, SASL), topic metadata
│   ├── codec/               # Decoder interface; raw + json; registry of decoders (avro/protobuf later)
│   ├── mutate/              # rule types, compiler (rules → Plan), applier, preview
│   ├── engine/
│   │   ├── record.go        # direct partition assignment, offset-for-timestamp, stop conditions
│   │   ├── source.go        # MessageSource iterator over tape / mixtape (k-way merge)
│   │   ├── schedule.go      # speed / loop / timestamp-shift math (pure, unit-tested)
│   │   ├── play.go          # replay with topic mapping, partitioning, dry-run
│   │   ├── perf.go          # loop / parallel / fixed-rate + ramp; in-memory dataset; producer pool
│   │   ├── probe.go         # end-to-end latency probe consumer
│   │   ├── lag.go           # consumer-group lag watcher
│   │   └── stats/           # counters + lock-free latency histogram (p50/p95/p99), 1s snapshots
│   ├── parquetio/           # tape/mixtape ↔ Parquet
│   ├── jobs/                # runner: lifecycle, cancel/stop, progress fan-out, history, interrupted-on-startup
│   ├── auth/                # Authenticator interface; basic (bcrypt) impl; sessions; OIDC later
│   ├── audit/               # audit event recording helpers
│   ├── api/                 # REST handlers, SSE hub, middleware (auth, audit, guardrails), DTOs
│   ├── metrics/             # Prometheus collectors
│   └── web/                 # embed.FS of built frontend (web/dist) + SPA fallback handler
├── web/                     # React + TS + Vite source; `npm run build` → web/dist
├── deploy/
│   ├── helm/kassette/       # Helm chart
│   ├── manifests/           # plain YAML rendered from the chart (make manifests)
│   └── compose/             # docker-compose.yml: Kafka (KRaft), Kassette, datagen; profile "backup": S3 (RustFS) + Litestream
├── docs/                    # design.md, kubernetes.md, backup-restore.md, screenshots
├── Dockerfile
└── Makefile
```

Main interfaces (sketch):

```go
// store
type Store interface {
    Connections() ConnectionRepo
    Tapes() TapeRepo           // incl. message writer/readers
    Mixtapes() MixtapeRepo
    MutationProfiles() ProfileRepo
    Jobs() JobRepo             // jobs + metrics samples
    Audit() AuditRepo
    Settings() SettingsRepo
    Sessions() SessionRepo
    Stats(ctx) (StorageStats, error)
    Ping(ctx) error
    Close() error
}
type MessageWriter interface { Append(ctx, []Message) error; Finish(ctx, TapeStats) error } // batched tx
type MessageIter   interface { Next(ctx) (Message, bool, error); Close() error }

// codec
type Decoder interface {
    Name() string
    Decode(topic string, headers []Header, b []byte) (Decoded, error) // Decoded → generic tree (map/slice/scalars)
    Encode(topic string, d Decoded, original []byte) ([]byte, error)    // for mutations; Avro/Proto reuse schema id
}

// engine
type Producer interface { Produce(ctx, *kgo.Record, func(*kgo.Record, error)) } // fakeable in tests
```

---

## 2. SQLite schema (`0001_init.sql`)

PRAGMAs at open: `journal_mode=WAL`, `synchronous=NORMAL`, `foreign_keys=ON`,
`busy_timeout=5000`. Single write connection + a pool of read connections.

```sql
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
-- 0002: added in the tape-browser step. Serves exact and prefix key filters
-- (1.0 s → 0.03 s on 820k messages) at ~18% lower recording throughput.
CREATE INDEX        messages_tape_key   ON messages(tape_id, key, seq);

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

CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL);
```

Phase-2 additions (not created now): `schemas(tape_id, registry_subject, schema_id, type, definition)`,
`users/roles`, `schedules`.

**Write path:** recorder appends to an in-memory buffer; flushes every 5,000 messages or
250 ms in one transaction with a prepared statement. Tape and topic stats are updated
at the same flush.

**Hand-edited messages:** editing a message never touches the source tape. The edit is
appended to a companion tape `"<name> (edits)"` (`kind='edited'`, `parent_tape_id` =
source), keeping the original topic/partition/timestamp. The UI then offers
"add to mixtape" so the edited message can be replayed next to (or instead of) the
original.

---

## 3. REST API (`/api/v1`, JSON)

Errors: `{"error":{"code":"...","message":"...","details":{}}}`. Lists use cursor
pagination (`?cursor=&limit=`) → `{"items":[...],"next_cursor":"..."}`.
All mutating calls need a session cookie + CSRF header (`X-Kassette-CSRF`).

**Auth**
| Method | Path | |
|---|---|---|
| POST | `/auth/login` | username/password → session cookie |
| POST | `/auth/logout` | |
| GET  | `/auth/me` | current user, auth provider |

**Connections**
| Method | Path | |
|---|---|---|
| GET    | `/connections` | list (no secrets; `has_password: true`) |
| POST   | `/connections` | create |
| GET/PUT/DELETE | `/connections/{id}` | PUT with omitted secret = keep existing |
| POST   | `/connections/test` | test unsaved config → broker count, topic count, latency |
| POST   | `/connections/{id}/test` | test saved |
| GET    | `/connections/{id}/topics?q=&regex=` | topics with partition counts |
| GET    | `/connections/{id}/groups` | consumer groups (for lag watching) |

**Tapes & messages**
| Method | Path | |
|---|---|---|
| GET    | `/tapes?q=&tag=` | library |
| GET/PATCH/DELETE | `/tapes/{id}` | PATCH: name, description, tags. DELETE: 409 `in_use` (with `used_by`) while mixtapes use it; `?force=true` removes those parts |
| POST   | `/tapes/{id}/duplicate` | |
| GET    | `/tapes/{id}/messages` | `topic, partition, key, key_mode(exact/prefix/contains), from_ms, to_ms, text, jsonpath, jsonpath_eq, cursor, limit` |
| GET    | `/tapes/{id}/messages/count` | same filters → count (separate, may be slow) |
| GET    | `/tapes/{id}/messages/{seq}` | full message: key/value as base64 + decoded views, headers |
| POST   | `/tapes/{id}/messages/{seq}/edits` | save edited copy → returns edit-tape id + seq |
| GET    | `/tapes/{id}/export.parquet` | streamed download (also creates an export job record) |
| POST   | `/tapes/import` | multipart Parquet upload → import job |

**Mixtapes**
| Method | Path | |
|---|---|---|
| GET/POST | `/mixtapes` | |
| POST   | `/mixtapes/count` | `{parts}` → count, to preview a selection before saving |
| GET/PUT/DELETE | `/mixtapes/{id}` | |
| POST   | `/mixtapes/{id}/parts` | append a selection (filter or seq ranges) |
| GET    | `/mixtapes/{id}/messages` | merged view, paginated |
| GET    | `/mixtapes/{id}/export.parquet` | |

**Mutation profiles**
| Method | Path | |
|---|---|---|
| GET/POST | `/mutation-profiles` | |
| GET/PUT/DELETE | `/mutation-profiles/{id}` | |
| POST   | `/mutation-profiles/preview` | `{rules, source:{tape_id|mixtape_id}, n, copy_index}` → before/after pairs + parse-failure count |

**Jobs**
| Method | Path | |
|---|---|---|
| POST | `/jobs/record` | connection, topics or regex, start (latest/earliest/timestamp), stop condition |
| POST | `/jobs/play` | source, target conn, topic map, profile, speed, loop, partitioning, timestamps, `confirm_name` for prod |
| POST | `/jobs/play/dry-run` | same body + `n` → preflight (target topics, partition counts) + first N messages exactly as they'd be sent (no job) |
| GET  | `/jobs/play/source?tape_id=\|mixtape_id=` | topics, partitions used, count, time range of a play source (for the mapping table) |
| POST | `/jobs/perf` | source, target, mode (loop/parallel/rate+ramp), uniqueness, producer tuning, probe, lag groups, `confirm_name` |
| POST | `/jobs/perf/estimate` | memory needed vs budget, message count, avg size |
| GET  | `/jobs?type=&status=&cursor=` | history |
| GET  | `/jobs/{id}` | detail + summary |
| GET  | `/jobs/{id}/metrics?since=` | stored 1 s samples (chart backfill) |
| POST | `/jobs/{id}/stop` | graceful: record keeps data / play finishes current batch |
| POST | `/jobs/{id}/cancel` | immediate abort |
| POST | `/jobs/stop-all` | |
| GET  | `/jobs/{id}/report.json` | download report |

**Live (SSE)**
| Method | Path | |
|---|---|---|
| GET | `/events` | global stream: job status changes, storage updates (header badge, job list) |
| GET | `/jobs/{id}/events` | per-second metrics samples + log lines + final status |

**System**
| Method | Path | |
|---|---|---|
| GET     | `/system/storage` | db size, WAL size, free/total disk on data volume |
| GET     | `/system/info` | version, build, config summary (no secrets) |
| GET/PUT | `/settings` | allow_prod_play, memory_budget_mb, producer defaults |
| GET     | `/audit?actor=&action=&connection_id=&cursor=` | |

**Outside `/api`:** `GET /healthz`, `GET /readyz`, `GET /metrics`, `/*` → SPA.

---

## 4. UI screens

Global shell: left nav, top bar with **Stop all jobs** button (red, confirm),
running-jobs indicator, storage indicator (db size / free disk), user menu.
Environment badges: local = grey, test = blue, staging = amber, prod = red.

1. **Login**
2. **Dashboard** — running jobs (mini sparklines), recent tapes, storage, quick actions (Record / Play / Perf).
3. **Connections** — table with env badge; create/edit drawer (security mode, CA cert, SASL, Schema Registry); "Test connection" result inline.
4. **Record** — connection picker → searchable topic multi-select or regex (live match preview) → start position → stop condition → Start. Then switches to the job view with per-topic counters, msg/s, bytes and a Stop button.
5. **Tape library** — table (name, tags, topics, time range, count, size, created); rename/tag inline, duplicate, delete, export, import button.
6. **Tape detail / message browser** — header stats; filter bar (topic, key, time range, text / JSONPath); virtualized, paged table; detail side panel with tabs *JSON · Text · Hex · Base64 · Headers*; row selection, shift-range selection, "select all matching filter" → *Save as / add to mixtape*; *Edit copy* dialog (key, value, headers).
7. **Mixtapes** — list + detail (its parts, merged message preview, play/perf/export shortcuts).
8. **Mutation profiles** — list + rule editor (value / key / header rule rows), sample tape picker, side-by-side before/after diff with copy index slider and parse-failure count.
9. **Play** — source, target connection with a large env badge, topic mapping table (target topic existence + partition count check), profile, speed (1×, presets, custom, max), loop, partitioning, timestamps; *Dry run* preview; prod-confirm modal (type the connection name).
10. **Perf** — like Play plus mode tabs (Loop / Parallel copies / Fixed rate + ramp steps), uniqueness (profile or auto-unique), producer tuning (advanced, collapsed), probe topic, consumer groups to watch, memory estimate vs budget.
11. **Job view (live report)** — status, params, charts: msg/s, MB/s, errors, ack latency p50/p95/p99, e2e latency (if probe), consumer lag (if groups); Stop/Cancel; export JSON.
12. **Job history** — filterable table, opens job view (static report).
13. **Settings** — allow play/perf to prod, memory budget, producer defaults, about/version.
14. **Audit log** — filterable table.

Frontend stack inside the listed constraints: React + TS + Vite, plain CSS modules
(no UI kit), self-hosted system font stack, no CDN.

---

## 5. Helm values structure

```yaml
image:
  repository: kassette
  tag: ""                      # defaults to .Chart.AppVersion
  pullPolicy: IfNotPresent
imagePullSecrets: []

# SQLite = single writer. Do not change.
replicaCount: 1                # template fails if != 1

auth:
  existingSecret: ""           # keys: KASSETTE_SECRET_KEY, KASSETTE_ADMIN_USER, KASSETTE_ADMIN_PASSWORD_HASH
  adminUser: admin             # used only when existingSecret is empty
  adminPasswordHash: ""        # bcrypt
  secretKey: ""                # 32 bytes base64; required when existingSecret is empty

config:                        # rendered to a ConfigMap → /etc/kassette/config.yaml
  logLevel: info
  logFormat: json
  memoryBudgetMB: 2048         # perf dataset budget (keep below resources.limits.memory)
  allowProdPlay: false         # initial value; UI setting overrides
  producerDefaults:
    compression: lz4
    lingerMs: 5
    batchMaxBytes: 1048576
    maxInflight: 5
    producers: 4
  extraEnv: []

persistence:
  size: 20Gi
  storageClass: ""             # use one with reclaimPolicy: Retain
  accessMode: ReadWriteOnce    # NFS not supported
  existingClaim: ""
  annotations: {}

litestream:
  enabled: false
  image: { repository: litestream/litestream, tag: "0.3.13" }
  restoreIfEmpty: true         # init container
  replica:
    url: s3://kassette-backups/kassette.db
    endpoint: ""               # MinIO e.g. http://minio:9000
    region: us-east-1
    forcePathStyle: true
    skipVerify: false
    existingSecret: ""         # LITESTREAM_ACCESS_KEY_ID / LITESTREAM_SECRET_ACCESS_KEY
    accessKeyId: ""
    secretAccessKey: ""
    syncInterval: 1s
    retention: 72h
  resources: {}

service:
  type: ClusterIP
  port: 8080
  annotations: {}

ingress:
  enabled: false
  className: ""
  annotations: {}              # SSE: proxy-buffering off, long read timeout
  hosts: [{ host: kassette.local, paths: [{ path: /, pathType: Prefix }] }]
  tls: []

resources:
  requests: { cpu: "1", memory: 1Gi }
  limits:   { cpu: "4", memory: 4Gi }

terminationGracePeriodSeconds: 60

metrics:
  serviceMonitor: { enabled: false, interval: 15s, labels: {} }

podSecurityContext: { runAsNonRoot: true, runAsUser: 65532, fsGroup: 65532 }
securityContext:    { readOnlyRootFilesystem: true, allowPrivilegeEscalation: false, capabilities: { drop: [ALL] } }
podAnnotations: {}
nodeSelector: {}
tolerations: []
affinity: {}
```

---

## 6. Engine notes (for review)

- **Merge order.** Play reads per-(topic, partition) streams in offset order and merges
  them with a heap keyed by `(timestamp_ms, topic order, partition, offset)`. That gives
  cross-topic timestamp order **and** keeps each partition's original order even when
  producer timestamps inside a partition are not monotonic. (A strict global sort by
  timestamp could reorder messages within a partition.) Streams are
  `(tape, topic, partition)`, so an "(edits)" tape in a mixtape is its own stream; ties
  sort by topic, partition, then tape. The mixtape *browser* sorts by
  `(timestamp, tape, seq)`, which differs from play order only when timestamps inside
  a partition go backwards.
- **Play preflight.** Before a job starts (and in every dry run) each target topic is
  checked: it must exist (no auto-create), and with "keep partitions" it needs at least
  as many partitions as the source used. Problems are reported per topic; the job is
  not created.
- **Timestamps.** `original`, `shift` (first message = play start, recorded gaps kept,
  loops continue one period later) and `send_time` (added in the play step: stamped at
  send). With `shift` at speeds above 1× timestamps run ahead of the clock; the
  preflight warns past one hour, because Kafka 4.0 rejects records stamped more than
  `log.message.timestamp.after.max.ms` (1 h default) in the future.
- **No delivery timeout.** franz-go measures `RecordDeliveryTimeout` from the record's
  own timestamp, so replaying old timestamps would fail at once. Play bounds retries
  (`RecordRetries(30)`) instead. Perf must do the same.
- **Prod targets.** Until the guardrails step, prod connections are record-only
  (play is refused by the engine, the API and the CLI alike).
- **Timing.** Absolute schedule, no drift: `send_at = start + (ts − ts0) / speed`; loop
  *k* adds `k × (span + gap)`. `max` skips waiting. Sleeps are coarse (≥1 ms), so
  batches go out in bursts at high speed multipliers.
- **Perf.** The dataset is loaded once into `[]record` (topic index, key, value,
  headers). Mutations are compiled into a plan; static parts are pre-applied and only
  per-copy fields (copy index, now, uuid) are computed per send. Several franz-go
  clients, configurable linger/batch/compression/in-flight. Fixed rate uses a token
  bucket refilled every 1 ms and dispatches in batches.
- **Stats.** Per-producer atomic counters + log-bucketed latency histogram, merged every
  second → SSE + `job_metrics` + Prometheus.
- **Record.** `kgo.ConsumePartitions` (no group, no commits). Start offsets from
  `ListOffsetsAfterMilli` for time windows; per-partition end offsets are captured at
  start for "to" bounds so the recording terminates.

- **Export / import (Parquet).** `internal/parquetio`: one row per message (`seq, topic,
  partition, offset, timestamp(ms), key?, value?, headers list<{key, value?}>`), zstd,
  50k-row row groups, tape details in `kassette.*` key/value metadata (format version 1).
  Null and empty bytes stay distinct, including header values. Mixtapes export in play order
  (the merge), so the imported tape plays the same way. A download is an export job; closing
  it cancels the job. Uploads are spooled to `<data>/tmp` (Parquet is read from the footer,
  so it needs random access) and removed when the job ends; leftovers are cleaned on start.
  Import accepts any file with `topic, partition, timestamp, key, value`; partition counts
  come from the metadata or from the data. Stopping an import keeps the rows read so far as
  an `incomplete` tape.
- **Metrics.** `internal/metrics` is a `jobs.Observer`: job samples and summaries carry
  cumulative counts, and the observer adds only the growth to Prometheus counters
  (`kassette_messages_total{direction}`, bytes, replay errors), so samples followed by the
  summary are not double-counted. DB and disk sizes are read when Prometheus scrapes.
- **Deployment.** The Helm chart follows §5. Additions: `litestream.nativeSidecar` (auto on
  Kubernetes ≥ 1.29, so the sidecar outlives Kassette on shutdown),
  `persistentVolumeClaimRetentionPolicy: Retain`, guards for replicaCount, the secret key
  and RWX access modes. Plain manifests in `deploy/manifests` are rendered from the chart.
  MinIO stopped publishing community images, so the local compose stack uses RustFS (an
  S3-compatible store) for the backup profile; nothing in Kassette or Litestream is specific
  to it.

---

## 7. Open questions / approvals needed

1. **Go version.** This machine has Go 1.22.5. Current franz-go and modernc.org/sqlite
   releases may need a newer Go. Plan: `go 1.23` in go.mod, and you install Go 1.23+
   (or I pin older library versions).
2. **Dependencies not in the spec.** Approve or reject each:
   - Parquet: `github.com/parquet-go/parquet-go`
   - YAML config: `gopkg.in/yaml.v3`
   - Password hashing: `golang.org/x/crypto` (bcrypt)
   - Prometheus: `github.com/prometheus/client_golang`
   - Integration tests: `github.com/testcontainers/testcontainers-go` (+ kafka module)
   - JSONPath: own minimal implementation (`$.a.b[0]`, no filters) — **no dependency**
   - CLI: stdlib `flag` with subcommands — **no dependency**
   - Frontend: `react-router`, `@tanstack/react-query`, `uplot` (small, fast charts).
     Dev only: `vitest`, `eslint`, `@testing-library/react`.
3. **Merge order.** OK with per-partition order winning over strict timestamp order (§6)?
4. **Hand edits.** OK with the companion "(edits)" tape approach (§2)?
5. **Git.** The folder is not a git repository yet. Run `git init` before step 2?
