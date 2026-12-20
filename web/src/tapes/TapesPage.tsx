import { useState } from "react";
import { Link, useNavigate, useSearchParams } from "react-router";
import { useQuery } from "@tanstack/react-query";
import { api, formatBytes, formatNumber, formatRange, formatTime, type Tape } from "../api";
import { StatusPill } from "../components/StatusPill";
import { TapeEditDrawer, useTapeActions } from "./actions";
import { ActionsMenu } from "../components/ActionsMenu";
import { ImportDrawer } from "./ImportDrawer";

export function TapesPage() {
  const navigate = useNavigate();
  const [editing, setEditing] = useState<Tape | null>(null);
  const { remove, duplicate } = useTapeActions();
  const [params] = useSearchParams();
  const highlight = Number(params.get("highlight") ?? 0);
  const [q, setQ] = useState("");
  const [importing, setImporting] = useState(false);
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
          <button className="btn" onClick={() => setImporting(true)}>
            Import…
          </button>
          <button className="btn btn--primary" onClick={() => navigate("/record")}>
            ● Record
          </button>
        </div>
      </div>
      {tapes.error && <div className="alert alert--error">{tapes.error.message}</div>}
      {(remove.error || duplicate.error) && <div className="alert alert--error">{(remove.error || duplicate.error)!.message}</div>}
      {tapes.data?.length === 0 ? (
        <div className="empty">{q ? "No tapes match." : "No tapes yet. Record one to get started."}</div>
      ) : (
        <div className="table-wrap">
          <table className="table table--clickable table--tight">
            <thead>
              <tr>
                <th>Name</th>
                <th>Status</th>
                <th>Topics</th>
                <th className="num">Messages</th>
                <th>Time range</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {tapes.data?.map((t) => (
                <tr key={t.id} className={t.id === highlight ? "row-highlight" : ""} onClick={() => navigate(`/tapes/${t.id}`)}>
                  <td className="tape-name">
                    <Link to={`/tapes/${t.id}`} className="strong" onClick={(e) => e.stopPropagation()}>
                      {t.name}
                    </Link>
                    {t.kind !== "recorded" && <span className={`pill ${t.kind === "edited" ? "pill--edited" : "pill--muted"}`} style={{ marginLeft: 6 }}>{t.kind}</span>}
                    {t.description && <div className="small muted clamp">{t.description}</div>}
                    {t.tags.length > 0 && (
                      <div className="tags">
                        {t.tags.map((tg) => (
                          <span key={tg} className="tag">
                            {tg}
                          </span>
                        ))}
                      </div>
                    )}
                    <div className="small muted">
                      {t.source_connection_name ? `from ${t.source_connection_name} · ` : ""}
                      {formatTime(t.created_at)}
                    </div>
                  </td>
                  <td>
                    <StatusPill status={t.status} />
                  </td>
                  <td className="small mono nowrap">
                    {t.topics.map((tt) => (
                      <div key={tt.topic} title={`${tt.partitions} partitions · ${formatBytes(tt.size_bytes)}`}>
                        {tt.topic} <span className="muted">({formatNumber(tt.record_count)})</span>
                      </div>
                    ))}
                  </td>
                  <td className="num nowrap">
                    {formatNumber(t.record_count)}
                    <div className="small muted">{formatBytes(t.size_bytes)}</div>
                  </td>
                  <td className="small nowrap">
                    {t.ts_min_ms
                      ? formatRange(t.ts_min_ms, t.ts_max_ms).map((line, i) => (
                          <div key={i} className={i ? "mono" : ""}>
                            {line}
                          </div>
                        ))
                      : "—"}
                  </td>
                  <td className="actions" onClick={(e) => e.stopPropagation()}>
                    <ActionsMenu
                      label={`Actions for ${t.name}`}
                      items={[
                        { label: "Open", onClick: () => navigate(`/tapes/${t.id}`) },
                        { label: "Rename / tags", onClick: () => setEditing(t) },
                        {
                          label: "Export Parquet",
                          onClick: () => (window.location.href = api.tapes.exportUrl(t.id)),
                          disabled: t.status === "recording" || t.status === "importing",
                        },
                        { label: "Duplicate", onClick: () => duplicate.mutate(t), disabled: t.status === "recording" || duplicate.isPending },
                        { label: "Delete…", onClick: () => remove.mutate(t), disabled: t.status === "recording" || remove.isPending, danger: true },
                      ]}
                    />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {editing && <TapeEditDrawer tape={editing} onClose={() => setEditing(null)} />}
      {importing && <ImportDrawer onClose={() => setImporting(false)} />}
    </div>
  );
}
