import { Link } from "react-router";
import { useMutation } from "@tanstack/react-query";
import {
  api,
  formatBytes,
  formatDuration,
  formatNumber,
  formatTime,
  terminalStatuses,
  type ExportSummary,
  type ImportParams,
  type ImportSummary,
  type Job,
  type MetricSample,
  type TransferSample,
} from "../api";
import { StatusPill } from "../components/StatusPill";
import type { LogLine } from "../hooks/jobs";
import { ActivityLog, Tile, useNow } from "./common";

const importStoppedBy: Record<string, string> = {
  end: "imported every row",
  user: "stopped by you; rows imported so far were kept as an incomplete tape",
  cancelled: "cancelled; rows imported so far were kept as an incomplete tape",
  error: "stopped by an error; rows imported so far were kept as an incomplete tape",
};

/** Job page for exports and imports. */
export function TransferJobView({ job, samples, logs }: { job: Job; samples: MetricSample<TransferSample>[]; logs: LogLine[] }) {
  const stop = useMutation({ mutationFn: () => api.jobs.stop(job.id) });
  const running = !terminalStatuses.includes(job.status);
  const now = useNow(running);
  const isImport = job.type === "import";
  const last = samples.at(-1)?.sample;
  const imp = isImport ? (job.summary as ImportSummary | undefined) : undefined;
  const exp = !isImport ? (job.summary as ExportSummary | undefined) : undefined;
  const params = job.params as ImportParams;
  const rows = imp?.rows ?? exp?.rows ?? last?.rows ?? 0;
  const total = last?.total ?? rows;
  const pct = total > 0 ? Math.min(100, (rows / total) * 100) : job.status === "succeeded" ? 100 : 0;
  const elapsed = job.started_at
    ? (job.finished_at ? new Date(job.finished_at).getTime() : now) - new Date(job.started_at).getTime()
    : 0;
  const tapeId = imp?.tape_id ?? job.tape_id;
  const topics = Object.entries(imp?.topics ?? {}).sort((a, b) => b[1] - a[1]);

  return (
    <div className="page">
      <div className="page-head">
        <div>
          <div className="crumbs">
            <Link to="/jobs">Jobs</Link> /
          </div>
          <h1 className="row-inline">
            {isImport ? "Import" : "Export"} #{job.id} <StatusPill status={job.status} />
          </h1>
          <p className="muted row-inline">
            {isImport ? (
              <>
                {params.file_name ? <span className="mono">{params.file_name}</span> : "uploaded file"} →{" "}
                {tapeId ? <Link to={`/tapes/${tapeId}`}>{imp?.tape_name ? `“${imp.tape_name}”` : `tape #${tapeId}`}</Link> : "new tape"}
              </>
            ) : (
              <>
                {job.tape_id ? "tape" : "mixtape"}{" "}
                <Link to={job.tape_id ? `/tapes/${job.tape_id}` : `/mixtapes/${job.mixtape_id}`}>
                  {exp?.name ? `“${exp.name}”` : `#${job.tape_id ?? job.mixtape_id}`}
                </Link>{" "}
                → Parquet download
              </>
            )}
          </p>
        </div>
        {running && isImport && (
          <div className="row-inline">
            <button
              className="btn btn--primary"
              disabled={job.status === "stopping" || stop.isPending}
              onClick={() => stop.mutate()}
              title="Stop reading the file; rows imported so far are kept"
            >
              ■ Stop
            </button>
          </div>
        )}
      </div>

      {job.error && <div className="alert alert--error">{job.error}</div>}
      {imp && !running && <div className="alert alert--info">Finished: {importStoppedBy[imp.stopped_by] ?? imp.stopped_by}.</div>}
      {!isImport && job.status === "cancelled" && (
        <div className="alert alert--warn">The download was closed before the file was complete; the partial file is not usable.</div>
      )}

      <div className="tiles">
        <Tile label={isImport ? "Imported" : "Written"} value={formatNumber(rows)} sub={total > 0 ? `of ${formatNumber(total)}` : undefined} />
        <Tile label="Rate" value={running && last ? `${formatNumber(Math.round(last.rate))}/s` : "—"} />
        <Tile
          label={isImport ? "Stored" : "File size"}
          value={formatBytes(imp?.bytes ?? exp?.file_bytes ?? last?.bytes ?? 0)}
          sub={isImport ? "keys + values + headers" : "Parquet, zstd"}
        />
        <Tile label="Elapsed" value={formatDuration(elapsed)} />
      </div>

      <section className="card">
        <div className="row-inline row-between">
          <h2 className="card-title">Progress</h2>
          <span className="small muted">
            {formatNumber(rows)} / {formatNumber(total)}
          </span>
        </div>
        <div className="bar bar--lg">
          <div className="bar-fill" style={{ width: `${pct}%` }} />
        </div>
      </section>

      {topics.length > 0 && (
        <section className="card">
          <h2 className="card-title">Per topic</h2>
          <table className="table table--plain">
            <thead>
              <tr>
                <th>Topic</th>
                <th className="num">Messages</th>
              </tr>
            </thead>
            <tbody>
              {topics.map(([t, n]) => (
                <tr key={t}>
                  <td className="mono">{t}</td>
                  <td className="num">{formatNumber(n)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </section>
      )}

      <div className="row2 row2--top">
        <ActivityLog logs={logs} />
        <section className="card">
          <h2 className="card-title">Details</h2>
          <dl className="kv">
            <dt>Created</dt>
            <dd>{formatTime(job.created_at)}</dd>
            {isImport && (
              <>
                <dt>Name</dt>
                <dd>{params.name || "from the file"}</dd>
                <dt>Tags</dt>
                <dd>{params.tags?.length ? params.tags.join(", ") : "from the file"}</dd>
              </>
            )}
            {!isImport && (
              <>
                <dt>Format</dt>
                <dd>Parquet (zstd), one row per message</dd>
              </>
            )}
          </dl>
        </section>
      </div>
    </div>
  );
}
