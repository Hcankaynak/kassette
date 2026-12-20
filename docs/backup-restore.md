# Backup and restore

All Kassette state is one SQLite file: connections, tapes, mixtapes and job history, in
`/data/kassette.db` (plus its `-wal` file while running). Back up that file and you have
backed up Kassette.

There are three ways, from most to least continuous:

| method | loses at most | restores | good for |
|--------|---------------|----------|----------|
| **Litestream** to S3 / MinIO | ~1 second | the whole database | production, Kubernetes |
| **Volume snapshots** (CSI) | since the last snapshot | the whole volume | clusters that already snapshot PVCs |
| **Parquet export** of tapes | — (manual) | single tapes | moving tapes between environments, archiving |

Keep `KASSETTE_SECRET_KEY` with every backup (in your secret manager, not in the bucket).
Without it, restored connections cannot decrypt their saved passwords.

## Litestream

[Litestream](https://litestream.io) runs next to Kassette, watches the SQLite WAL and ships
every change to object storage within `syncInterval` (1 s). It also writes a full snapshot every
`snapshotInterval` (24 h) and keeps `retention` (72 h) of history, so you can restore to any
point in that window.

### Kubernetes

```bash
kubectl -n kassette create secret generic kassette-litestream \
  --from-literal=LITESTREAM_ACCESS_KEY_ID=... \
  --from-literal=LITESTREAM_SECRET_ACCESS_KEY=...

helm upgrade --install kassette deploy/helm/kassette -n kassette \
  --set auth.existingSecret=kassette-auth \
  --set litestream.enabled=true \
  --set litestream.replica.url=s3://my-bucket/kassette/kassette.db \
  --set litestream.replica.existingSecret=kassette-litestream
  # MinIO / other S3-compatible stores:
  # --set litestream.replica.endpoint=http://minio.minio:9000
  # --set litestream.replica.forcePathStyle=true
```

On AWS with IRSA (or GKE / Azure workload identity), leave the secret out and annotate the
service account (`serviceAccount.annotations`); Litestream uses the pod's identity.

The bucket must exist; Litestream does not create it. Give the credentials read, write, list
and delete on the bucket path (delete is needed to enforce the retention).

The pod then runs:

1. **`litestream-restore`** (init container): if `/data/kassette.db` does not exist and the
   bucket has a backup, it restores the newest one. On a first install (no backup yet) or a
   normal restart (file present) it does nothing.
2. **`kassette`**, and **`litestream`** replicating. On Kubernetes ≥ 1.29 the sidecar is a
   native sidecar, so it starts before Kassette and stops after it, and the last writes before
   a shutdown are shipped too.

Check it:

```bash
kubectl -n kassette logs kassette-0 -c litestream          # "snapshot written", "wal segment written"
kubectl -n kassette logs kassette-0 -c litestream-restore  # "database already exists, skipping" on restarts
```

### Locally (Docker Compose)

```bash
make up-backup
```

This adds an S3-compatible store and the same restore/replicate pair to the local stack. The
store is RustFS, because MinIO no longer publishes community images; for Litestream it is
just S3. Its console is at http://localhost:9001 (`kassette` / `kassette-dev-secret`), bucket
`kassette-backups`.

## Restore scenarios

### Lost or deleted volume (Kubernetes)

The init container handles it: give the pod an empty volume and it restores before Kassette
starts.

```bash
kubectl -n kassette scale statefulset kassette --replicas=0
kubectl -n kassette delete pvc data-kassette-0        # only if the old one is gone or broken
kubectl -n kassette scale statefulset kassette --replicas=1
kubectl -n kassette logs kassette-0 -c litestream-restore
```

Use the same `KASSETTE_SECRET_KEY` as before.

### Restore to a point in time

Stop Kassette, then restore into an empty location with `-timestamp`:

```bash
kubectl -n kassette scale statefulset kassette --replicas=0
kubectl -n kassette run ls-restore --rm -it --restart=Never \
  --image=litestream/litestream:0.3.13 \
  --overrides='{"spec":{"securityContext":{"runAsUser":65532,"fsGroup":65532},
    "volumes":[{"name":"data","persistentVolumeClaim":{"claimName":"data-kassette-0"}},
               {"name":"cfg","configMap":{"name":"kassette-litestream"}}],
    "containers":[{"name":"r","image":"litestream/litestream:0.3.13",
      "envFrom":[{"secretRef":{"name":"kassette-litestream"}}],
      "command":["sh","-c","mv /data/kassette.db /data/kassette.db.before-restore; rm -f /data/kassette.db-wal /data/kassette.db-shm; litestream restore -config /etc/litestream.yml -timestamp 2026-12-20T10:00:00Z /data/kassette.db"],
      "volumeMounts":[{"name":"data","mountPath":"/data"},{"name":"cfg","mountPath":"/etc/litestream.yml","subPath":"litestream.yml"}]}]}}'
kubectl -n kassette scale statefulset kassette --replicas=1
```

`litestream snapshots -config /etc/litestream.yml /data/kassette.db` (same pod spec) lists what
is available. Delete `kassette.db.before-restore` once you are happy.

### Moving to another cluster

Install the chart in the new cluster with the same bucket URL, the same Litestream credentials
and the same `KASSETTE_SECRET_KEY`. The new pod restores on first start. **Stop the old
instance first**: two Kassettes replicating to the same path overwrite each other's backups.
Use a new path (`.../kassette-v2.db`) if both must run.

### Without Kubernetes

```bash
docker run --rm --user 65532:65532 \
  -e LITESTREAM_ACCESS_KEY_ID=... -e LITESTREAM_SECRET_ACCESS_KEY=... \
  -v kassette-data:/data -v $PWD/deploy/compose/litestream.yml:/etc/litestream.yml:ro \
  litestream/litestream:0.3.13 restore -config /etc/litestream.yml -if-db-not-exists /data/kassette.db
```

This is the restore that was tested: a fresh volume was restored from the bucket, a second
Kassette was started on it, and it showed every tape and connection of the live instance,
including a tape imported seconds before (still only in the WAL).

## Verify your backups

A backup you have not restored is a hope. Once a month, or after changing anything about
storage:

1. Restore into a scratch volume (the `docker run` above, or the pod spec with another PVC).
2. Start a Kassette on it with the same secret key (`kassette serve --data <dir>`).
3. Check that the newest tapes are there and that a connection still **Test**s green.

`litestream_replica_validation_total` and the sidecar logs show replication errors. Alert on
the logs, or on the bucket's newest object age.

## Volume snapshots

If your cluster takes CSI `VolumeSnapshot`s, they work too: SQLite in WAL mode is crash-consistent,
so a snapshot taken while running restores like a power cut. Recent transactions may be
missing; tapes are never corrupted. Restore by creating a PVC from the snapshot and pointing
`persistence.existingClaim` at it.

## Parquet exports

Exports are for **tapes**, not for the instance: they carry no connections, mixtapes or job
history. Use them to move a tape to another environment or keep it beyond the backup retention:

```bash
kassette export --tape smoke -o smoke.parquet      # CLI, against the local data directory
curl -OJ http://kassette:8080/api/v1/tapes/12/export.parquet
curl -F file=@smoke.parquet -F name=smoke http://kassette:8080/api/v1/tapes/import
```
