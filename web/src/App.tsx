import { NavLink, Navigate, Route, Routes } from "react-router";
import { useQuery } from "@tanstack/react-query";
import { api, formatBytes } from "./api";
import { ConnectionsPage } from "./connections/ConnectionsPage";

// Screens are enabled as each build step lands.
const nav: { to: string; label: string; ready: boolean }[] = [
  { to: "/dashboard", label: "Dashboard", ready: false },
  { to: "/connections", label: "Connections", ready: true },
  { to: "/record", label: "Record", ready: false },
  { to: "/tapes", label: "Tapes", ready: false },
  { to: "/mixtapes", label: "Mixtapes", ready: false },
  { to: "/profiles", label: "Mutation profiles", ready: false },
  { to: "/play", label: "Play", ready: false },
  { to: "/perf", label: "Perf", ready: false },
  { to: "/jobs", label: "Jobs", ready: false },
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
          <div className="topbar-spacer" />
          <StorageIndicator />
        </header>
        <main className="content">
          <Routes>
            <Route path="/" element={<Navigate to="/connections" replace />} />
            <Route path="/connections" element={<ConnectionsPage />} />
            <Route path="*" element={<div className="empty">Page not found.</div>} />
          </Routes>
        </main>
      </div>
    </div>
  );
}
