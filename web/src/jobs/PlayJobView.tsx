import { Link } from "react-router";
import { useMutation, useQuery } from "@tanstack/react-query";
import {
  api,
  formatBytes,
  formatDuration,
  formatNumber,
  formatTime,
  terminalStatuses,
  type Connection,
  type Job,
  type MetricSample,
  type PlayParams,
  type PlaySample,
  type PlaySummary,
} from "../api";
import { EnvBadge } from "../components/EnvBadge";
import { Sparkline } from "../components/Sparkline";
import { StatusPill } from "../components/StatusPill";
import type { LogLine } from "../hooks/jobs";
import { ActivityLog, Tile, useNow } from "./common";

const stoppedByText: Record<string, string> = {
  end: "played to the end",
  user: "stopped by you after the messages already sent were delivered",
  cancelled: "aborted",
  error: "stopped by an error",
};

const num = (v: number) => (v >= 100 ? v.toFixed(0) : v.toFixed(1));
const ms = (v: number) => `${num(v)} ms`;

export function PlayJobView({
  job,
  samples,
  logs,
  conn,
}: {
  job: Job<PlayParams, PlaySummary>;
  samples: MetricSample<PlaySample>[];
  logs: LogLine[];
  conn?: Connection;
}) {
  const stop = useMutation({ mutationFn: () => api.jobs.stop(job.id) });
  const cancel = useMutation({ mutationFn: () => api.jobs.cancel(job.id) });
  const running = !terminalStatuses.includes(job.status);
  const now = useNow(running);

  const p = job.params;
  const sum = job.summary;
  const last = samples.at(-1)?.sample;
  const elapsed = job.started_at
    ? (job.finished_at ? new Date(job.finished_at).getTime() : now) - new Date(job.started_at).getTime()
    : 0;
  const acked = sum?.acked ?? last?.acked ?? 0;
  const sent = sum?.sent ?? last?.sent ?? 0;
  const errors = sum?.errors ?? last?.errors ?? 0;
  const bytes = sum?.bytes ?? last?.bytes ?? 0;
  const loops = p.loop_forever ? 0 : p.loops ?? 1;
  const loopNow = last?.loop ?? (sum ? sum.loops_completed : 0);
  const loopPct = last && last.loop_total > 0 ? Math.min(100, (last.loop_sent / last.loop_total) * 100) : sum?.stopped_by === "end" ? 100 : 0;
  const topics = Object.entries(sum?.topics ?? last?.topics ?? {}).sort((a, b) => b[1] - a[1]);
  const maxTopic = Math.max(1, ...topics.map(([, n]) => n));
  // The summary names the source only at the end; look it up meanwhile.
  const srcInfo = useQuery({
    queryKey: ["play-source-name", job.tape_id, job.mixtape_id],
    queryFn: () => (job.tape_id ? api.tapes.get(job.tape_id) : api.mixtapes.get(job.mixtape_id!)).then((x) => x.name),
    enabled: !sum?.source?.name && !!(job.tape_id || job.mixtape_id),
    staleTime: Infinity,
  });
  const srcName = sum?.source?.name ?? srcInfo.data;
  const srcLink = job.tape_id ? `/tapes/${job.tape_id}` : `/mixtapes/${job.mixtape_id}`;
  const speed = p.max_speed ? "max" : `${p.speed ?? 1}×`;
  const lat = running ? last?.latency : sum?.latency;
  const mapped = Object.entries(p.topic_map ?? {});

  return (
    <div className="page">
      <div className="page-head">
        <div>
          <div className="crumbs">
            <Link to="/jobs">Jobs</Link> /
          </div>
          <h1 className="row-inline">
            Replay #{job.id} <StatusPill status={job.status} />
          </h1>
          <p className="muted row-inline">
            {job.tape_id ? "tape" : "mixtape"} <Link to={srcLink}>{srcName ? `“${srcName}”` : `#${job.tape_id ?? job.mixtape_id}`}</Link>
            <span>
              at {speed}
              {loops === 0 ? ", until stopped" : loops > 1 ? `, ${loops} times` : ""}
            </span>
          </p>
        </div>
        <div className="row-inline">
          {running && (
            <>
              <button
                className="btn btn--primary"
                disabled={job.status === "stopping" || stop.isPending}
                onClick={() => stop.mutate()}
                title="Send nothing new; wait until messages already sent are delivered"
              >
                ■ Stop
              </button>
              <button
                className="btn btn--danger-solid"
                disabled={cancel.isPending}
                onClick={() => confirm("Abort the replay now? Messages still buffered in the producer may not be delivered.") && cancel.mutate()}
              >
                Abort
              </button>
            </>
          )}
          {!running && (
            <>
              <Link className="btn" to={`/play?${job.tape_id ? `tape=${job.tape_id}` : `mixtape=${job.mixtape_id}`}`}>
                ▶ Play again…
              </Link>
              <a className="btn" href={api.jobs.reportUrl(job.id)} download>
                Download report
              </a>
            </>
          )}
        </div>
      </div>

      <div className={`target-banner ${conn ? `target-banner--${conn.environment}` : ""}`}>
        <span className="target-banner-label">Target</span>
        {conn ? (
          <>
            <strong>{conn.name}</strong>
            <EnvBadge env={conn.environment} large />
            <span className="mono small muted">{conn.bootstrap_servers.join(", ")}</span>
          </>
        ) : (
          <strong>{sum?.target ?? "connection deleted"}</strong>
        )}
      </div>

      {job.error && job.status !== "succeeded" && <div className="alert alert--error">{job.error}</div>}
      {sum && (
        <div className={`alert ${job.status === "succeeded" ? "alert--ok" : "alert--warn"}`}>
          Delivered <strong>{formatNumber(sum.acked)}</strong> of {formatNumber(sum.sent)} messages ({formatBytes(sum.bytes)}) in{" "}
          {formatDuration(sum.duration_ms)}
          {sum.loops_completed > 1 || loops !== 1 ? `, ${sum.loops_completed} loop${sum.loops_completed === 1 ? "" : "s"} completed` : ""}:{" "}
          {stoppedByText[sum.stopped_by] ?? sum.stopped_by}.
          {sum.errors > 0 && <span> {formatNumber(sum.errors)} failed.</span>}
          {sum.max_behind_ms >= 1000 && (
            <span className="muted"> At worst {formatDuration(sum.max_behind_ms)} behind schedule: the target could not keep up with this speed.</span>
          )}
        </div>
      )}

      <div className="tiles">
        <Tile label="Delivered" value={formatNumber(acked)} sub={sent > acked ? `${formatNumber(sent - acked)} in flight` : undefined} />
        <Tile
          label="Rate"
          value={running && last ? `${formatNumber(last.rate)}/s` : "—"}
          sub={running && last ? `${formatBytes(last.byte_rate)}/s` : formatBytes(bytes)}
        />
        <Tile label="Ack latency p50 / p99" value={lat && (lat.p50_ms || lat.p99_ms) ? `${num(lat.p50_ms)} / ${ms(lat.p99_ms)}` : "—"} sub={lat?.p95_ms ? `p95 ${ms(lat.p95_ms)}` : undefined} />
        <Tile label="Loop" value={loops === 0 ? `${loopNow || 1} / ∞` : `${Math.max(loopNow, 1)} / ${loops}`} />
        <Tile label="Elapsed" value={formatDuration(elapsed)} />
        <Tile label="Errors" value={formatNumber(errors)} tone={errors > 0 ? "bad" : undefined} />
      </div>

      <section className="card">
        <div className="row-inline row-between">
          <h2 className="card-title">Progress{loops !== 1 ? " of this loop" : ""}</h2>
          <span className="small muted">
            {last ? `${formatNumber(last.loop_sent)} / ${formatNumber(last.loop_total)}` : sum ? `${formatNumber(sum.source.count)} messages per loop` : ""}
          </span>
        </div>
        <div className="bar bar--lg">
          <div className="bar-fill" style={{ width: `${loopPct}%` }} />
        </div>
        {running && last && last.wait_ms >= 1000 && (
          <div className="small muted">Waiting for the next message, due in {formatDuration(last.wait_ms)} (recorded gap ÷ speed).</div>
        )}
        {running && last && last.behind_ms >= 1000 && (
          <div className="alert alert--warn">
            {formatDuration(last.behind_ms)} behind schedule: the target does not keep up with {speed}. Messages still go out in order.
          </div>
        )}
      </section>

      <section className="card">
        <h2 className="card-title">Delivered per second</h2>
        <Sparkline values={samples.map((s) => s.sample.rate)} label="messages delivered per second" />
      </section>

      <section className="card">
        <h2 className="card-title">Per target topic</h2>
        {topics.length === 0 ? (
          <div className="muted small">{running ? "Waiting for the first message…" : "Nothing delivered."}</div>
        ) : (
          <table className="table table--plain">
            <thead>
              <tr>
                <th>Topic</th>
                <th className="num">Delivered</th>
                <th style={{ width: "45%" }} />
              </tr>
            </thead>
            <tbody>
              {topics.map(([t, n]) => (
                <tr key={t}>
                  <td className="mono">{t}</td>
                  <td className="num">{formatNumber(n)}</td>
                  <td>
                    <div className="bar">
                      <div className="bar-fill" style={{ width: `${(n / maxTopic) * 100}%` }} />
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </section>

      <div className="row2 row2--top">
        <ActivityLog logs={logs} />
        <section className="card">
          <h2 className="card-title">Settings</h2>
          <dl className="kv">
            <dt>Speed</dt>
            <dd>{p.max_speed ? "max (no waiting)" : `${p.speed ?? 1}×`}</dd>
            <dt>Repeat</dt>
            <dd>
              {loops === 0 ? "until stopped" : loops === 1 ? "once" : `${loops} times`}
              {p.loop_gap_ms ? `, ${formatDuration(p.loop_gap_ms)} pause` : ""}
            </dd>
            <dt>Topics</dt>
            <dd className="mono small">{mapped.length ? mapped.map(([a, b]) => `${a} → ${b}`).join(", ") : "same names"}</dd>
            <dt>Partitions</dt>
            <dd>{p.partitioning === "key" ? "hash by key" : "keep"}</dd>
            <dt>Timestamps</dt>
            <dd>{p.timestamps === "shift" ? "shifted to now" : p.timestamps === "send_time" ? "send time" : "original"}</dd>
            <dt>Compression</dt>
            <dd>{p.compression ?? "lz4"}</dd>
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
