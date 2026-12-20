import { useEffect, useState } from "react";
import { formatTime } from "../api";
import type { LogLine } from "../hooks/jobs";

export function Tile({ label, value, sub, tone }: { label: string; value: string; sub?: string; tone?: "bad" | "warn" }) {
  return (
    <div className={`tile ${tone ? `tile--${tone}` : ""}`}>
      <div className="tile-label">{label}</div>
      <div className="tile-value">{value}</div>
      {sub && <div className="tile-sub">{sub}</div>}
    </div>
  );
}

/** Current time, ticking every second while active. */
export function useNow(active: boolean) {
  const [now, setNow] = useState(Date.now());
  useEffect(() => {
    if (!active) return;
    const t = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(t);
  }, [active]);
  return now;
}

export function ActivityLog({ logs }: { logs: LogLine[] }) {
  return (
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
  );
}
