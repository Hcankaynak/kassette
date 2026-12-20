import { Link, NavLink, Navigate, Route, Routes } from "react-router";
import { useMutation, useQuery } from "@tanstack/react-query";
import { api, formatBytes } from "./api";
import { ConnectionsPage } from "./connections/ConnectionsPage";
import { useRunningJobs } from "./hooks/jobs";
import { JobPage } from "./jobs/JobPage";
import { JobsPage } from "./jobs/JobsPage";
import { RecordPage } from "./record/RecordPage";
import { PlayPage } from "./play/PlayPage";
import { TapesPage } from "./tapes/TapesPage";
import { TapeDetailPage } from "./tapes/TapeDetailPage";
import { MixtapePage, MixtapesPage } from "./mixtapes/MixtapesPage";

// Screens are enabled as each build step lands.
const nav: { to: string; label: string; ready: boolean }[] = [
  { to: "/dashboard", label: "Dashboard", ready: false },
  { to: "/connections", label: "Connections", ready: true },
  { to: "/record", label: "Record", ready: true },
  { to: "/tapes", label: "Tapes", ready: true },
  { to: "/mixtapes", label: "Mixtapes", ready: true },
  { to: "/profiles", label: "Mutation profiles", ready: false },
  { to: "/play", label: "Play", ready: true },
  { to: "/perf", label: "Perf", ready: false },
  { to: "/jobs", label: "Jobs", ready: true },
  { to: "/settings", label: "Settings", ready: false },
  { to: "/audit", label: "Audit log", ready: false },
];

function StorageIndicator() {
  const { data } = useQuery({ queryKey: ["storage"], queryFn: api.system.storage, refetchInterval: 30_000 });
  if (!data) return null;
  const used = data.db_bytes + data.wal_bytes;
  const pctFree = data.disk_total_bytes ? (data.disk_free_bytes / data.disk_total_bytes) * 100 : 100;
  return (
    <div className={`storage ${pctFree < 10 ? "storage--low" : ""}`} title="Database size / free disk on the data volume">
      <span>DB {formatBytes(used)}</span>
      {data.disk_total_bytes > 0 && <span>· {formatBytes(data.disk_free_bytes)} free</span>}
    </div>
  );
}

function JobsIndicator() {
  const running = useRunningJobs();
  const stopAll = useMutation({ mutationFn: api.jobs.stopAll });
  return (
    <div className="row-inline">
      <Link to="/jobs" className={`running ${running.length ? "running--on" : ""}`}>
        {running.length ? `● ${running.length} running` : "No jobs running"}
      </Link>
      <button
        className="btn btn--sm btn--danger-solid"
        disabled={running.length === 0 || stopAll.isPending}
        title="Cancel every running job immediately"
        onClick={() => {
          if (confirm(`Stop ALL ${running.length} running job(s) now?`)) stopAll.mutate();
        }}
      >
        ■ Stop all jobs
      </button>
    </div>
  );
}

export function App() {
  const { data: info } = useQuery({ queryKey: ["info"], queryFn: api.system.info, staleTime: Infinity });
  return (
    <div className="shell">
      <aside className="sidebar">
        <div className="brand">
          <svg width="28" height="20" viewBox="0 0 28 18" aria-hidden>
            <rect width="28" height="18" rx="3" fill="currentColor" />
            <circle cx="9" cy="9" r="3.2" fill="var(--accent)" />
            <circle cx="19" cy="9" r="3.2" fill="var(--accent)" />
          </svg>
          <span>Kassette</span>
        </div>
        <nav>
          {nav.map((n) =>
            n.ready ? (
              <NavLink key={n.to} to={n.to} className="nav-item">
                {n.label}
              </NavLink>
            ) : (
              <span key={n.to} className="nav-item nav-item--soon" title="Coming in a later build step">
                {n.label}
              </span>
            ),
          )}
        </nav>
        <div className="sidebar-foot">{info?.version && <span>{/^\d/.test(info.version) ? `v${info.version}` : info.version}</span>}</div>
      </aside>
      <div className="main">
        <header className="topbar">
          <JobsIndicator />
          <div className="topbar-spacer" />
          <StorageIndicator />
        </header>
        <main className="content">
          <Routes>
            <Route path="/" element={<Navigate to="/connections" replace />} />
            <Route path="/connections" element={<ConnectionsPage />} />
            <Route path="/record" element={<RecordPage />} />
            <Route path="/tapes" element={<TapesPage />} />
            <Route path="/tapes/:id" element={<TapeDetailPage />} />
            <Route path="/mixtapes" element={<MixtapesPage />} />
            <Route path="/mixtapes/:id" element={<MixtapePage />} />
            <Route path="/play" element={<PlayPage />} />
            <Route path="/jobs" element={<JobsPage />} />
            <Route path="/jobs/:id" element={<JobPage />} />
            <Route path="*" element={<div className="empty">Page not found.</div>} />
          </Routes>
        </main>
      </div>
    </div>
  );
}
