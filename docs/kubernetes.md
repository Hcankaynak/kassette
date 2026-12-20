# Running Kassette on Kubernetes

Kassette is one process with one SQLite database file. On Kubernetes that means:

- a **StatefulSet with exactly one replica** (the chart refuses any other `replicaCount`);
- a **ReadWriteOnce** PersistentVolumeClaim mounted at `/data` (database: `/data/kassette.db`);
- optionally a **Litestream** sidecar that streams every change to S3 / MinIO, plus an init
  container that restores the database when the volume is empty.

You scale Kassette up with CPU and memory, not out with replicas. One pod records and replays
hundreds of thousands of messages per second.

## Install with Helm

```bash
kubectl create namespace kassette
kubectl -n kassette create secret generic kassette-auth \
  --from-literal=KASSETTE_SECRET_KEY="$(openssl rand -base64 32)"

helm install kassette deploy/helm/kassette -n kassette \
  --set auth.existingSecret=kassette-auth \
  --set persistence.storageClass=<a class with reclaimPolicy: Retain>

kubectl -n kassette rollout status statefulset/kassette
kubectl -n kassette port-forward svc/kassette 8080:8080
```

`KASSETTE_SECRET_KEY` encrypts the Kafka passwords and keys you save in connections. **Keep a
copy outside the cluster.** A restored database is useless for those connections without the
same key: the tapes stay readable, but you would have to re-enter the connection passwords.

For a quick try you can pass the key inline (`--set auth.secretKey=...`) and the chart creates the
Secret. Keep keys out of values files you commit.

### Without Helm

[`deploy/manifests/kassette.yaml`](../deploy/manifests/kassette.yaml) (no backup) and
[`deploy/manifests/kassette-litestream.yaml`](../deploy/manifests/kassette-litestream.yaml) are
the chart rendered with defaults. The commands to run are at the top of each file. Regenerate
them with `make manifests` after changing the chart.

## Values you will want to set

| value | default | why |
|-------|---------|-----|
| `image.repository` / `image.tag` | `kassette` / chart appVersion | your registry |
| `persistence.storageClass` | cluster default | pick one with `reclaimPolicy: Retain` (below) |
| `persistence.size` | `20Gi` | tapes are about the size of the payloads; leave headroom for the WAL and imports |
| `resources` | 1 CPU / 1Gi request, 4 CPU / 4Gi limit | max-speed replays use several cores |
| `config.memoryBudgetMB` | `2048` | perf dataset budget; keep it well below the memory limit |
| `ingress.*` | off | see [Ingress](#ingress) |
| `litestream.*` | off | see [docs/backup-restore.md](backup-restore.md) |
| `metrics.serviceMonitor.enabled` | `false` | Prometheus Operator |

All values, with comments: [`deploy/helm/kassette/values.yaml`](../deploy/helm/kassette/values.yaml).

## Storage: Retain, block storage, no NFS

- **Use `reclaimPolicy: Retain`.** With the usual `Delete` policy, deleting the PVC (by hand, or
  by tooling that cleans up a namespace) deletes the disk and every tape on it. The StatefulSet
  sets `persistentVolumeClaimRetentionPolicy: Retain`, so `helm uninstall` and scale-down keep
  the PVC. The StorageClass decides what happens to the disk once the PVC is gone.

  ```yaml
  apiVersion: storage.k8s.io/v1
  kind: StorageClass
  metadata: { name: kassette-retain }
  provisioner: ebs.csi.aws.com        # your CSI driver
  reclaimPolicy: Retain
  allowVolumeExpansion: true
  volumeBindingMode: WaitForFirstConsumer
  parameters: { type: gp3 }
  ```

  An existing PV can be switched in place:
  `kubectl patch pv <name> -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'`.

- **Block storage only** (EBS, Persistent Disk, Azure Disk, Ceph RBD, Longhorn, local PVs).
  **NFS, EFS, Azure Files, CephFS and other shared file systems are not supported.** SQLite
  relies on POSIX locks and memory-mapped WAL files, which those systems do not provide reliably.
  The result is a corrupt database, sometimes weeks later. The chart rejects
  `ReadWriteMany`. It cannot detect an NFS-backed `ReadWriteOnce` class, so check yours.

- To reuse a volume you already have: `persistence.existingClaim=<pvc>`.

## Updates and restarts

On SIGTERM, Kassette stops taking new jobs and stops running ones gracefully:

- recordings keep everything written so far;
- replays wait for in-flight messages to be acknowledged;
- every job is marked `interrupted`.

Then the HTTP server drains and the database is closed. `terminationGracePeriodSeconds: 60`
leaves room for that. Jobs do not resume after a restart; start them again from the job page.

`helm upgrade` restarts the pod when the config or secrets change (checksum annotations). With
one replica there is a short gap during the restart: the old pod must release the volume
before the new one mounts it.

## Ingress

Live job pages use Server-Sent Events, and imports upload large files. Behind ingress-nginx
the chart's default annotations handle both:

```yaml
nginx.ingress.kubernetes.io/proxy-buffering: "off"          # SSE events arrive immediately
nginx.ingress.kubernetes.io/proxy-request-buffering: "off"  # stream uploads
nginx.ingress.kubernetes.io/proxy-read-timeout: "3600"      # long-lived event streams
nginx.ingress.kubernetes.io/proxy-send-timeout: "3600"
nginx.ingress.kubernetes.io/proxy-body-size: "0"            # no upload limit (the app caps one file at 32 GiB)
```

For other controllers, turn off response buffering for `/api/v1/jobs/*/events` and raise the
read timeout and body size limit to match.

## Health and metrics

| endpoint | use |
|----------|-----|
| `/healthz` | liveness and startup probes: the process answers |
| `/readyz` | readiness: the database answers |
| `/metrics` | Prometheus |

Kassette metrics:

| metric | type | labels |
|--------|------|--------|
| `kassette_jobs_running` | gauge | `type` (record, play, perf, export, import) |
| `kassette_jobs_started_total` | counter | `type` |
| `kassette_jobs_finished_total` | counter | `type`, `status` (succeeded, failed, cancelled, interrupted) |
| `kassette_job_duration_seconds` | histogram | `type` |
| `kassette_messages_total` | counter | `direction` (recorded, replayed, imported, exported) |
| `kassette_message_bytes_total` | counter | `direction` |
| `kassette_replay_errors_total` | counter | messages the target did not acknowledge |
| `kassette_db_size_bytes`, `kassette_db_wal_size_bytes` | gauge | |
| `kassette_disk_free_bytes`, `kassette_disk_total_bytes` | gauge | the data volume |
| `kassette_build_info` | gauge | `version` |

Go runtime and process metrics are included. With backups on, the Litestream sidecar serves its
own metrics on port `9090` (`ls-metrics`).

Useful queries:

```promql
sum by (direction) (rate(kassette_messages_total[1m]))        # messages/s
rate(kassette_replay_errors_total[5m]) > 0                    # replays losing messages
kassette_disk_free_bytes / kassette_disk_total_bytes < 0.15    # volume filling up
increase(kassette_jobs_finished_total{status="failed"}[1h])
```

The pod carries `prometheus.io/scrape` annotations (`metrics.podAnnotations`). With the
Prometheus Operator, set `metrics.serviceMonitor.enabled=true`.

## Security

The image is distroless and runs as UID 65532 with a read-only root filesystem, no capabilities
and the RuntimeDefault seccomp profile. It writes only to `/data` (the volume) and `/tmp`
(an emptyDir). The service account token is not mounted: Kassette does not call the Kubernetes
API.

Sign-in arrives with the auth step. Until then, do not expose Kassette outside a trusted
network: anyone who reaches it can read tapes and replay into non-production clusters.

## Troubleshooting

| symptom | cause |
|---------|-------|
| `replicaCount must be 1` | by design; see the top of this page |
| `set auth.secretKey ... or auth.existingSecret` | the chart needs a key (see Install) |
| Pod stuck in `ContainerCreating` after a node failure | the RWO volume is still attached to the old node; wait for the attach/detach controller or detach it in your cloud console |
| `database is locked` / corrupt database | the volume is on NFS or another shared file system |
| Job page stops updating behind a proxy | response buffering is on (see Ingress) |
| Import fails with `413` | the proxy body size limit (see Ingress) |
