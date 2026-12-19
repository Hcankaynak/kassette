import { useState } from "react";
import { useNavigate, useSearchParams } from "react-router";
import { useQuery } from "@tanstack/react-query";
import { api, formatBytes, formatNumber, formatTime } from "../api";
import { StatusPill } from "../components/StatusPill";

// Minimal library for the record step; the full browser (messages, rename,
// delete, mixtapes, export) is the next build step.
export function TapesPage() {
  const navigate = useNavigate();
  const [params] = useSearchParams();
  const highlight = Number(params.get("highlight") ?? 0);
  const [q, setQ] = useState("");
  const tapes = useQuery({
    queryKey: ["tapes", q],
    queryFn: () => api.tapes.list(q),
    refetchInterval: (query) => (query.state.data?.some((t) => t.status === "recording") ? 2000 : false),
  });

  return (
    <div className="page">
      <div className="page-head">
        <div>
          <h1>Tapes</h1>
          <p className="muted">Recorded topics, ready to replay.</p>
        </div>
        <div className="row-inline">
          <input className="search" placeholder="Search tapes…" value={q} onChange={(e) => setQ(e.target.value)} />
          <button className="btn btn--primary" onClick={() => navigate("/record")}>
            ● Record
          </button>
        </div>
      </div>
      {tapes.error && <div className="alert alert--error">{tapes.error.message}</div>}
      {tapes.data?.length === 0 ? (
        <div className="empty">{q ? "No tapes match." : "No tapes yet. Record one to get started."}</div>
      ) : (
        <div className="table-wrap">
          <table className="table">
            <thead>
              <tr>
                <th>Name</th>
                <th>Status</th>
                <th>Topics</th>
                <th className="num">Messages</th>
                <th className="num">Size</th>
                <th>Message time range</th>
                <th>Source</th>
                <th>Created</th>
              </tr>
            </thead>
            <tbody>
              {tapes.data?.map((t) => (
                <tr key={t.id} className={t.id === highlight ? "row-highlight" : ""}>
                  <td>
                    <div className="strong">{t.name}</div>
                    {t.description && <div className="small muted">{t.description}</div>}
                    {t.tags.length > 0 && (
                      <div className="tags">
                        {t.tags.map((tg) => (
                          <span key={tg} className="tag">
                            {tg}
                          </span>
                        ))}
                      </div>
                    )}
                  </td>
                  <td>
                    <StatusPill status={t.status} />
                  </td>
                  <td className="small mono">
                    {t.topics.map((tt) => (
                      <div key={tt.topic} title={`${tt.partitions} partitions · ${formatBytes(tt.size_bytes)}`}>
                        {tt.topic} <span className="muted">({formatNumber(tt.record_count)})</span>
                      </div>
                    ))}
                  </td>
                  <td className="num">{formatNumber(t.record_count)}</td>
                  <td className="num">{formatBytes(t.size_bytes)}</td>
                  <td className="small">
                    {t.ts_min_ms ? (
                      <>
                        {formatTime(t.ts_min_ms)}
                        <br />
                        {formatTime(t.ts_max_ms)}
                      </>
                    ) : (
                      "—"
                    )}
                  </td>
                  <td className="small">{t.source_connection_name || "—"}</td>
                  <td className="small">{formatTime(t.created_at)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
