# Kassette

Record Kafka topics and play them back: anywhere, at any speed, as many times as you like.

A recording is a **tape**. A hand-picked selection of messages from one or more tapes is a
**mixtape**. Tapes keep everything Kafka gave you, byte for byte: keys, values, headers,
partitions, offsets and timestamps, with null kept distinct from empty.

- **Record** topics from any cluster (PLAINTEXT, SSL, SASL PLAIN/SCRAM), bounded by time, count
  or duration, or until you stop.
- **Browse** tapes: filter by topic, partition, key, time or text; view JSON, text or hex; copy a
  message and edit it.
- **Play** a tape or mixtape into a cluster at 1×, 10× or max speed, with loops, topic renaming,
  partition mapping and timestamp shifting. Production connections are record-only.
- **Export / import** tapes as Parquet: move them between environments, or query them with DuckDB.
- **Operate**: one static binary or a distroless image, SQLite on one volume, Prometheus
  `/metrics`, a Helm chart, continuous backup with Litestream.

## Quick start (Docker)

Needs Docker with Compose v2.

```bash
make up            # Kafka + Kassette + a generator writing gw.quotes / gw.orders / gw.trades
open http://localhost:8080
```

1. **Connections → New connection**: bootstrap `kafka:19092`, environment `local`, then **Test**.
2. **Record**: choose the connection and the `gw.*` topics, then start. Stop it after a few seconds.
3. **Tapes**: open the tape, filter it, select messages and **Save to mixtape**.
4. **Play**: replay the tape into new topics (for example `gw.orders → play.gw.orders`) at 10×.
5. **Export** on a tape page downloads a Parquet file; **Tapes → Import…** loads one back.

`make down` stops everything. Volumes are kept, and so are your tapes.

With backups: `make up-backup` adds a local S3 store and a Litestream sidecar
(see [docs/backup-restore.md](docs/backup-restore.md)).

## Run the published image

Every push to `main` publishes `ghcr.io/hcankaynak/kassette:latest` (linux/amd64 and arm64).

```bash
export KASSETTE_SECRET_KEY="$(openssl rand -base64 32)"   # keep it: it encrypts saved Kafka passwords
make up-latest     # Kafka + the latest image, nothing built locally
open http://localhost:8080
```

Or without Kafka: `docker run -p 8080:8080 -e KASSETTE_SECRET_KEY=... -v kassette-data:/data ghcr.io/hcankaynak/kassette:latest`.

## Quick start (binary)

```bash
make build                       # needs Go 1.26 (auto-downloaded) and Node 22
make kafka-up                    # or bring your own Kafka
make run                         # http://localhost:8080, data in ./data
```

Run without the UI:

```bash
bin/kassette record --bootstrap localhost:9092 --topics gw.orders,gw.quotes --duration 30s --name smoke
bin/kassette play --tape smoke --bootstrap localhost:9092 --map gw.orders=play.gw.orders --speed 10
bin/kassette export --tape smoke -o smoke.parquet
bin/kassette import --name smoke-copy smoke.parquet
```

`kassette <command> -h` lists every flag.

## Parquet format

One row per message. Query a file directly:

```sql
-- duckdb
SELECT topic, partition, "offset", timestamp, CAST(key AS VARCHAR) AS key, CAST(value AS VARCHAR) AS value
FROM 'smoke.parquet' WHERE topic = 'gw.orders' LIMIT 10;
```

| column      | type                         | notes                                              |
|-------------|------------------------------|----------------------------------------------------|
| `seq`       | int64                        | order within the file (play order for mixtapes)    |
| `topic`     | string                       |                                                    |
| `partition` | int32                        |                                                    |
| `offset`    | int64                        | offset in the source cluster                       |
| `timestamp` | timestamp(ms, UTC)           | the record timestamp                               |
| `key`       | binary, nullable             | null ≠ empty                                       |
| `value`     | binary, nullable             | null = tombstone                                   |
| `headers`   | list<{key string, value binary nullable}> | order and duplicates kept             |

Tape details (name, description, tags, source, topics with partition counts) are stored in the
file's key/value metadata under `kassette.*`. Import accepts files from other tools as long as
they have `topic`, `partition`, `timestamp`, `key` and `value`. Files are zstd-compressed:
in tests, an 820k-message tape became 30 MB and exported in under 4 s.

## Kubernetes

```bash
helm install kassette deploy/helm/kassette -n kassette --create-namespace \
  --set auth.secretKey="$(openssl rand -base64 32)"
kubectl -n kassette port-forward svc/kassette 8080:8080
```

Plain manifests (no Helm) are in [deploy/manifests](deploy/manifests). Read
[docs/kubernetes.md](docs/kubernetes.md) before relying on it: Kassette is a **single pod** with
SQLite on a **ReadWriteOnce** volume. Use a StorageClass with `reclaimPolicy: Retain`; NFS is not
supported. Turn on the Litestream backup.

## pcap vs Kassette

Both can "replay traffic". They work at different layers.

|                          | pcap (tcpdump / Wireshark + replay tools)                  | Kassette                                               |
|--------------------------|-------------------------------------------------------------|--------------------------------------------------------|
| Captures                 | TCP packets on an interface                                 | Kafka records, through the consumer API                |
| Needs                    | Access to the network path or host; root / capabilities     | Read access to the topics (ACLs), nothing on the host  |
| TLS / SASL traffic       | Encrypted. You need keys, or you capture nothing useful     | Works: the client authenticates like any consumer      |
| Replays into             | The same addresses; rewriting IPs, ports and sequence numbers is fragile | Any cluster, any topic names, any partition count |
| Replay semantics         | Byte streams: broker state, idempotence and offsets do not line up | New records produced normally, acked by the target |
| Timing                   | Packet timing                                               | Record timestamps, scaled (1×, 10×, max), looped       |
| Browse / edit            | Protocol dissector, read-only                               | Filter, search, view JSON or hex, edit a copy, build mixtapes |
| Load testing             | Not really                                                  | Max-speed replays with ack latency and error counts    |
| Good for                 | Debugging the wire protocol, client bugs, network issues    | Reproducing data issues, seeding test environments, regression and load tests |

Use pcap when the bytes on the wire are the question. Use Kassette when the messages are.

## Development

```bash
make test               # Go + web unit tests
make test-integration   # against a real Kafka (Testcontainers)
make lint
make help               # every target
```

Layout: `cmd/kassette` (CLI and server), `internal/engine` (record, play, export/import),
`internal/store` (SQLite), `internal/api` (HTTP + SSE), `web/` (React UI, embedded into the
binary), `deploy/` (compose, Helm, manifests). The design is in [docs/design.md](docs/design.md).
