import { Link, useNavigate } from "react-router";
import { useQuery } from "@tanstack/react-query";
import { api, formatDuration, formatNumber, formatTime, terminalStatuses } from "../api";
import { EnvBadge } from "../components/EnvBadge";
import { StatusPill } from "../components/StatusPill";

export function JobsPage() {
  const navigate = useNavigate();
  // Refreshed by the global event stream (useRunningJobs invalidates ["jobs"]).
  const jobs = useQuery({ queryKey: ["jobs"], queryFn: () => api.jobs.list({ limit: 200 }) });
  const conns = useQuery({ queryKey: ["connections"], queryFn: api.connections.list });
  const connById = new Map(conns.data?.map((c) => [c.id, c]));

  return (
    <div className="page">
      <div className="page-head">
        <div>
          <h1>Jobs</h1>
          <p className="muted">Recordings, replays and load tests: running and past.</p>
        </div>
        <div className="row-inline">
          <button className="btn" onClick={() => navigate("/play")}>
            ▶ New replay
          </button>
          <button className="btn btn--primary" onClick={() => navigate("/record")}>
            ● New recording
          </button>
        </div>
      </div>
      {jobs.error && <div className="alert alert--error">{jobs.error.message}</div>}
      {jobs.data?.length === 0 ? (
        <div className="empty">No jobs yet. Start by recording a tape.</div>
      ) : (
        <div className="table-wrap">
          <table className="table">
            <thead>
              <tr>
                <th>#</th>
                <th>Type</th>
                <th>Status</th>
                <th>Connection</th>
                <th>Tape / source</th>
                <th className="num">Messages</th>
                <th>Started</th>
                <th>Duration</th>
              </tr>
            </thead>
            <tbody>
              {jobs.data?.map((j) => {
                const c = j.connection_id ? connById.get(j.connection_id) : undefined;
                const end = j.finished_at ? new Date(j.finished_at).getTime() : Date.now();
                const dur = j.started_at ? end - new Date(j.started_at).getTime() : 0;
                return (
                  <tr key={j.id} className="row-link" onClick={() => navigate(`/jobs/${j.id}`)}>
                    <td>
                      <Link to={`/jobs/${j.id}`} onClick={(e) => e.stopPropagation()}>
                        {j.id}
                      </Link>
                    </td>
                    <td className="cap">{j.type}</td>
                    <td>
                      <StatusPill status={j.status} />
                    </td>
                    <td>
                      {c ? (
                        <span className="row-inline">
                          {c.name} <EnvBadge env={c.environment} />
                        </span>
                      ) : (
                        <span className="muted">—</span>
                      )}
                    </td>
                    <td>
                      {j.type === "play" ? (
                        <span>
                          ▶ {j.summary?.source?.name ?? (j.tape_id ? `tape #${j.tape_id}` : `mixtape #${j.mixtape_id}`)}
                        </span>
                      ) : j.type === "export" ? (
                        <span>⇩ {j.summary?.name ?? (j.tape_id ? `tape #${j.tape_id}` : `mixtape #${j.mixtape_id}`)}</span>
                      ) : j.type === "import" ? (
                        <span>⇧ {j.summary?.tape_name ?? j.params?.name ?? j.params?.file_name ?? "—"}</span>
                      ) : (
                        (j.params?.name ?? "—")
                      )}
                    </td>
                    <td className="num">
                      {j.summary?.records !== undefined
                        ? formatNumber(j.summary.records)
                        : j.summary?.acked !== undefined
                          ? formatNumber(j.summary.acked)
                          : j.summary?.rows !== undefined
                            ? formatNumber(j.summary.rows)
                            : "—"}
                    </td>
                    <td className="small">{formatTime(j.started_at)}</td>
                    <td className="small">{terminalStatuses.includes(j.status) ? formatDuration(dur) : "running"}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
