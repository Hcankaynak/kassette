import { useEffect, useState } from "react";
import { Link, useParams } from "react-router";
import { useMutation, useQuery } from "@tanstack/react-query";
import {
  api,
  formatBytes,
  formatDuration,
  formatNumber,
  formatTime,
  terminalStatuses,
  type RecordParams,
  type RecordSample,
  type RecordSummary,
} from "../api";
import { EnvBadge } from "../components/EnvBadge";
import { Sparkline } from "../components/Sparkline";
import { StatusPill } from "../components/StatusPill";
import { useJobStream } from "../hooks/jobs";

const stoppedByText: Record<string, string> = {
  end: "reached the end of every partition",
  to_time: "reached the end time",
  max_messages: "recorded the requested number of messages",
  duration: "ran for the requested duration",
  user: "stopped by you",
  cancelled: "cancelled; messages recorded so far were kept",
  error: "stopped by an error; messages recorded so far were kept",
};

function Tile({ label, value, sub }: { label: string; value: string; sub?: string }) {
  return (
    <div className="tile">
      <div className="tile-label">{label}</div>
      <div className="tile-value">{value}</div>
      {sub && <div className="tile-sub">{sub}</div>}
    </div>
  );
}

function useNow(active: boolean) {
  const [now, setNow] = useState(Date.now());
  useEffect(() => {
    if (!active) return;
    const t = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(t);
  }, [active]);
  return now;
}

export function JobPage() {
  const id = Number(useParams().id);
  const { job, samples, logs, error } = useJobStream<RecordSample>(id);
  const conns = useQuery({ queryKey: ["connections"], queryFn: api.connections.list });
  const stop = useMutation({ mutationFn: () => api.jobs.stop(id) });
  const cancel = useMutation({ mutationFn: () => api.jobs.cancel(id) });

  const running = !!job && !terminalStatuses.includes(job.status);
  const now = useNow(running);

  if (error && !job) return <div className="alert alert--error">{error}</div>;
  if (!job) return <div className="empty">Loading job…</div>;

  const p = job.params as RecordParams;
  const summary = job.summary as RecordSummary | undefined;
  const last = samples.at(-1)?.sample;
  const conn = conns.data?.find((c) => c.id === job.connection_id);
  const elapsed = job.started_at
    ? (job.finished_at ? new Date(job.finished_at).getTime() : now) - new Date(job.started_at).getTime()
    : 0;
  const records = summary?.records ?? last?.records ?? 0;
  const bytes = summary?.bytes ?? last?.bytes ?? 0;
  const topics = summary?.topics ?? last?.topics ?? {};
  const topicRows = Object.entries(topics).sort((a, b) => b[1].records - a[1].records);
  const maxTopic = Math.max(1, ...topicRows.map(([, c]) => c.records));
  const title = job.type === "record" ? `Recording #${job.id}` : `${job.type} #${job.id}`;

  return (
    <div className="page">
      <div className="page-head">
        <div>
          <div className="crumbs">
            <Link to="/jobs">Jobs</Link> /
          </div>
          <h1 className="row-inline">
            {title} <StatusPill status={job.status} />
          </h1>
          <p className="muted row-inline">
            {conn ? (
              <>
                from <strong>{conn.name}</strong> <EnvBadge env={conn.environment} />
              </>
            ) : (
              "connection deleted"
            )}
            <span>· tape “{p.name}”</span>
            {job.tape_id ? (
              <Link to={`/tapes?highlight=${job.tape_id}`} className="small">
                view in library →
              </Link>
            ) : null}
          </p>
        </div>
        <div className="row-inline">
          {running && (
            <>
              <button
                className="btn btn--primary"
                disabled={job.status === "stopping" || stop.isPending}
                onClick={() => stop.mutate()}
                title="Finish now and keep the tape as complete"
              >
                ■ Stop &amp; keep
              </button>
              <button
                className="btn btn--danger-solid"
                disabled={cancel.isPending}
                onClick={() => confirm("Abort the recording? Messages recorded so far are kept, but the tape is marked incomplete.") && cancel.mutate()}
              >
                Abort
              </button>
            </>
          )}
          {!running && (
            <a className="btn" href={api.jobs.reportUrl(job.id)} download>
              Download report
            </a>
          )}
        </div>
      </div>

      {job.error && job.status !== "succeeded" && <div className="alert alert--error">{job.error}</div>}
      {summary && (
        <div className={`alert ${job.status === "succeeded" ? "alert--ok" : "alert--warn"}`}>
          Recorded <strong>{formatNumber(summary.records)}</strong> messages ({formatBytes(summary.bytes)}) in{" "}
          {formatDuration(summary.duration_ms)}: {stoppedByText[summary.stopped_by] ?? summary.stopped_by}.
          {summary.ts_min_ms ? (
            <span className="muted">
              {" "}
              Message times {formatTime(summary.ts_min_ms)} → {formatTime(summary.ts_max_ms)}.
            </span>
          ) : null}
        </div>
      )}

      <div className="tiles">
        <Tile label="Messages" value={formatNumber(records)} />
        <Tile label="Rate" value={running && last ? `${formatNumber(last.rate)}/s` : "—"} sub={running && last ? `${formatBytes(last.byte_rate)}/s` : undefined} />
        <Tile label="Size" value={formatBytes(bytes)} />
        <Tile label="Elapsed" value={formatDuration(elapsed)} />
        <Tile
          label="Partitions"
          value={last?.bounded ? `${last.partitions_done}/${last.partitions_total}` : String(last?.partitions_total ?? summary?.partitions ?? "—")}
          sub={last?.bounded ? "done" : running ? "live" : undefined}
        />
      </div>

      <section className="card">
        <h2 className="card-title">Messages per second</h2>
        <Sparkline values={samples.map((s) => s.sample.rate)} label="messages per second" />
      </section>

      <section className="card">
        <h2 className="card-title">Per topic</h2>
        {topicRows.length === 0 ? (
          <div className="muted small">{running ? "Waiting for messages…" : "No messages."}</div>
        ) : (
          <table className="table table--plain">
            <thead>
              <tr>
                <th>Topic</th>
                <th className="num">Messages</th>
                <th className="num">Size</th>
                <th style={{ width: "35%" }} />
              </tr>
            </thead>
            <tbody>
              {topicRows.map(([t, c]) => (
                <tr key={t}>
                  <td className="mono">{t}</td>
                  <td className="num">{formatNumber(c.records)}</td>
                  <td className="num">{formatBytes(c.bytes)}</td>
                  <td>
                    <div className="bar">
                      <div className="bar-fill" style={{ width: `${(c.records / maxTopic) * 100}%` }} />
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </section>

      <div className="row2 row2--top">
        <section className="card">
          <h2 className="card-title">Activity</h2>
          {logs.length === 0 ? (
            <div className="muted small">Events appear here while the page is open.</div>
          ) : (
            <ul className="log">
              {logs.map((l, i) => (
                <li key={i} className={`log-${l.level}`}>
                  <span className="muted">{formatTime(l.t).slice(11)}</span> {l.msg}
                </li>
              ))}
            </ul>
          )}
        </section>
        <section className="card">
          <h2 className="card-title">Settings</h2>
          <dl className="kv">
            <dt>Topics</dt>
            <dd className="mono small">{p.topics?.join(", ") ?? `/${p.topic_regex}/`}</dd>
            <dt>Start</dt>
            <dd>{p.start === "timestamp" ? formatTime(p.from_ms) : p.start}</dd>
            <dt>Stop</dt>
            <dd>
              {[
                p.stop.at_end && "current end",
                p.stop.to_ms && `time ${formatTime(p.stop.to_ms)}`,
                p.stop.max_messages && `${formatNumber(p.stop.max_messages)} messages`,
                p.stop.duration_ms && formatDuration(p.stop.duration_ms),
              ]
                .filter(Boolean)
                .join(" or ") || "manual"}
            </dd>
            <dt>Started</dt>
            <dd>{formatTime(job.started_at)}</dd>
            <dt>By</dt>
            <dd>{job.created_by}</dd>
          </dl>
        </section>
      </div>
    </div>
  );
}
