# Build "Kassette": a record/replay and load-testing app for Kafka topics

## Context
We have a gateway service that receives data from an expensive, hard-to-replicate
external source and writes it to several Kafka topics. Today we test by replaying
pcap captures into the gateway. Instead, we want to record the gateway's OUTPUT
topics once and replay them any number of times into any Kafka-based system, so
downstream services can be tested without the external source or the gateway.
Think "tcpdump + tcpreplay, but for Kafka topics", delivered as a web app with an
admin panel. We also want performance tests built by multiplying recordings
(e.g. 1,000 recorded messages × 100).

Kassette uses a cassette metaphor throughout: a recording is a **tape**, a
selection of messages from one or more tapes is a **mixtape**, and replay controls
use play / loop / speed language.

## Tech stack
- Backend: Go, one static binary (CGO_ENABLED=0).
- Kafka client: github.com/twmb/franz-go (plus kadm for admin operations).
- Frontend: React + TypeScript + Vite, built to static files and embedded in the
  Go binary with `embed.FS`. No separate web server. No CDN assets (no external
  fonts or scripts), because the app must work in air-gapped networks.
- Storage: SQLite through the pure-Go driver modernc.org/sqlite, WAL mode on.
  All data access goes through a `Store` interface so a Postgres implementation
  can be added later without changes elsewhere.
- Live updates: Server-Sent Events (or WebSocket) for job progress and charts.
- Export/import format for tapes: Parquet (readable with DuckDB).
- Payloads are treated as opaque bytes everywhere. JSON-aware features in v1;
  Avro/Protobuf + Schema Registry in phase 2 (design the decoder interface now).
- Config: env vars and an optional YAML file; the UI manages connections at
  runtime.

## Core architecture
- `internal/engine`: record, replay, mutate and perf logic, with no HTTP
  knowledge. Both the web API and a CLI call it.
- `internal/store`: the Store interface plus the SQLite implementation and
  migrations (embedded SQL migration files, run at startup).
- `internal/api`: REST API (JSON) + SSE endpoints.
- `internal/codec`: payload decoders (raw, JSON; Avro/Protobuf later).
- `internal/mutate`: mutation rules engine.
- `internal/jobs`: job runner (record, replay, perf) with cancel, progress and
  history. Jobs that are running when the process stops are marked
  "interrupted" on the next startup.
- `cmd/kassette`: one binary with subcommands: `serve` (web app), and CLI
  commands `record`, `play`, `perf`, `export`, `import`, so CI pipelines can
  use Kassette without the UI.

## Data model (SQLite)
- connections: id, name, environment label (local | test | staging | prod),
  bootstrap servers, security settings (SASL/SSL), optional Schema Registry URL,
  encrypted secrets, created_at.
- tapes: id, name, description, source connection, topics, time range,
  record count, size, tags, created_at.
- messages: tape_id, seq, topic, partition, offset, timestamp_ms, key (blob),
  value (blob), headers (blob, encoded), plus indexes on (tape_id, seq),
  (tape_id, topic), (tape_id, timestamp_ms).
- mixtapes: id, name, definition (list of tape + filter, or explicit message
  ids).
- mutation_profiles: id, name, rules (JSON).
- jobs: id, type, status, params (JSON), started/finished, summary report (JSON),
  metrics time series (JSON or a separate table).
Store large tapes efficiently: insert in batches inside transactions.

## Features / screens

### 1. Connections
- Add, edit or delete Kafka clusters: bootstrap servers, PLAINTEXT / SSL /
  SASL-PLAIN / SASL-SCRAM, optional CA cert, optional Schema Registry.
- "Test connection" button: list topics and broker count.
- Every connection has an environment label shown with a colored badge
  everywhere it appears.
- Secrets are encrypted at rest with a key from the env var
  `KASSETTE_SECRET_KEY` and never returned to the browser after saving.

### 2. Record a tape
- Choose a connection, pick topics from a searchable list (multi-select or
  regex).
- Stop condition: time window (from/to, using offset-for-timestamp lookup),
  message count, duration, or manual stop.
- Must not commit offsets or join consumer groups (use direct partition
  assignment), so it never disturbs the system being recorded.
- Live counter per topic, messages/s and size; stop button.

### 3. Tape library and message browser
- List of tapes with size, topics, time range, tags; rename, delete, duplicate.
- Message table with server-side pagination: filter by topic, key, time range,
  and text/JSON-path match on the value.
- Message detail: pretty JSON, raw text, hex/base64, headers.
- Select single messages, ranges, or "everything matching this filter" and save
  them as a mixtape.
- Edit one message by hand (key, value, headers) to build edge cases, saved as a
  copy so the original tape is never changed.
- Export a tape or mixtape to Parquet and import a Parquet file as a tape, so
  tapes can move between environments.
- A storage usage indicator (database size and free disk space on the data
  volume).

### 4. Mutation profiles ("change the necessary fields")
Reusable rule sets applied when playing:
- JSON path rules on the value: set a fixed value, set to now (timestamp in a
  chosen format), append the copy index, add a number × copy index, random
  UUID, random value from a list, remove a field.
- Key rules: keep, append copy index, template (e.g. `{key}-{copy}`).
- Header rules: add, set, remove.
- Before/after preview on sample messages from a chosen tape.
- Messages that fail to parse as JSON are passed through unchanged and counted.

### 5. Play (replay) a tape or mixtape
- Choose the source (tape or mixtape), target connection, topic mapping
  (source topic → target topic, default same name), optional mutation profile.
- Merge all topics by original timestamp and produce in that order
  (cross-topic ordering matters).
- Speed: 1.0 (original timing), any multiplier (e.g. 10×), or max.
- Loop: N times or until stopped.
- Partitioning: keep the original partition (error if the target topic has
  fewer partitions) or hash by key.
- Timestamps: original, or shifted so that the first message is "now" while
  keeping relative gaps.
- Dry run: show the first N messages exactly as they would be sent.

### 6. Perf mode (load testing)
Multiply a tape or mixtape:
1. Loop: play N times in a row (soak testing).
2. Parallel copies: N copies at once, each with a random start offset (jitter),
   simulating N× more external sources.
3. Fixed rate: cycle through the messages at a target rate (e.g. 50,000 msg/s)
   for a duration, with optional ramp steps (e.g. 10k → 100k msg/s over 5 min)
   to find the breaking point.

Copies must not be identical (to avoid deduplication, compaction overwrites and
hot partitions): require a mutation profile or enable "auto-unique" (append the
copy index to the key; timestamps shifted to now).

Every perf message carries headers: `x-kassette-run`, `x-kassette-copy`,
`x-kassette-seq`, `x-kassette-sent-at` (unix nanos).

Performance requirements:
- Load the messages for the run into memory and pre-compute mutations where
  possible.
- The app must not be the bottleneck: target 200k+ msg/s from one pod for
  ~1 KB messages. Use batching (linger, batch size), compression (configurable,
  default lz4), enough in-flight requests and several producer goroutines.
- Resource limits must be respected; warn when the selected data does not fit
  the configured memory budget.

### 7. Jobs and live reports
- Live charts (updated each second over SSE): sent msg/s, MB/s, errors, producer
  ack latency p50/p95/p99.
- Optional probe: consume an output topic of the system under test, read
  `x-kassette-sent-at`, and chart end-to-end latency percentiles.
- Optional consumer lag: watch one or more consumer groups of the system under
  test and chart their lag.
- Job history with saved reports; export a report as JSON.
- Cancel a running job at any time.

## Safety guardrails
- Connections labeled `prod` are record-only by default. Playing or perf to a
  prod connection must be enabled in settings AND confirmed each time by typing
  the connection name.
- Every play/perf screen shows the target connection and its environment badge
  prominently.
- A global "stop all jobs" button.
- Authentication: basic login in v1 (admin user from env vars
  `KASSETTE_ADMIN_USER` / `KASSETTE_ADMIN_PASSWORD_HASH`), with session
  cookies; design so OIDC can be added later.
- An audit log of who started which job against which connection.

## Kubernetes deployment (data must survive restarts and redeploys)
- Dockerfile: multi-stage build (Node for frontend, Go for backend), final image
  distroless or scratch, runs as non-root, listens on 8080.
- Health endpoints: `/healthz` (liveness) and `/readyz` (readiness, checks the
  DB).
- Helm chart (plus plain manifests generated from it) with:
  - a StatefulSet with exactly 1 replica (SQLite allows one writer; document
    this clearly).
  - a PersistentVolumeClaim (ReadWriteOnce, configurable size and StorageClass)
    mounted at /data; the DB file at /data/kassette.db. Do not support NFS for
    the data volume and warn about it in the docs.
  - a Litestream sidecar (optional, enabled by a value) that continuously
    replicates the SQLite DB to S3-compatible storage (e.g. MinIO in air-gapped
    networks), and an init container that restores the DB from the replica if
    the volume is empty.
  - a Service, an optional Ingress, a Secret for the secret key and admin
    credentials, and resource requests/limits.
  - documentation telling users to use a StorageClass or PersistentVolume with
    `reclaimPolicy: Retain` so deleting the release does not delete data.
- Graceful shutdown: on SIGTERM, stop jobs cleanly, flush writes, mark running
  jobs as interrupted, and close the DB.
- Prometheus metrics endpoint `/metrics` (jobs, rates, errors, DB size).

## Phase 2 (design for it, do not build yet)
- Schema Registry: during record, save the schemas used; during play, register
  them on the target registry and rewrite the schema IDs in the wire format;
  Avro/Protobuf-aware mutation rules. Also support uploading a .proto file for
  Protobuf without a registry.
- A Postgres implementation of the Store interface for multi-replica setups.
- OIDC login and roles (viewer, operator, admin).
- Scheduled jobs (e.g. nightly soak test).
- A Testcontainers helper so CI tests can call `play("burst_traffic")`.

## Quality bar
- Unit tests: merge ordering across topics, speed/timing math, mutation rules,
  Parquet round trip (binary-safe, null keys and values, headers), Store
  implementation.
- Integration tests with Testcontainers (Kafka in Docker): record 3 topics →
  play → verify order and content; perf parallel ×10 → verify keys differ and
  messages spread across partitions; restart the app → verify tapes still
  exist.
- docker-compose for local development: single-node Kafka (KRaft), MinIO,
  Kassette, plus a small sample data generator that produces realistic test
  traffic to record.
- README with screenshots, a quick start, the Kubernetes guide, a backup and
  restore guide, and a short "pcap vs Kassette" section.
- Makefile targets: build, test, lint, docker, helm-lint, release
  (cross-compile linux/amd64, linux/arm64, darwin, windows for the CLI).

## How to work
1. First propose the package layout, the SQLite schema, the REST API list, the
   UI screen list and the Helm values structure. Wait for my approval.
2. Then build in this order, with passing tests before each next step:
   connections → record → tape browser → play → mutation profiles → perf +
   live reports → export/import → auth + guardrails → Docker + Helm + Litestream.
3. Ask me before adding any dependency not listed above.
4. After each step, give me a short summary of what works and how to try it
   locally.