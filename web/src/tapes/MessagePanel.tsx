import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { api, formatBytes, formatTime, type Message } from "../api";
import { b64ToBytes, hexDump, prettyJSON, utf8 } from "./browse";

type Tab = "json" | "text" | "hex" | "base64" | "headers";

function Bytes({ b64, tab }: { b64: string | null; tab: Tab }) {
  const b = b64ToBytes(b64);
  if (b === null) return <div className="muted small">null</div>;
  if (b.length === 0) return <div className="muted small">empty (0 bytes)</div>;
  let body: string;
  switch (tab) {
    case "json":
      body = prettyJSON(b) ?? "";
      if (!body) return <div className="muted small">Not JSON. Try the Text or Hex tab.</div>;
      break;
    case "text": {
      const t = utf8(b);
      body = t.text;
      if (!t.valid) return (
        <>
          <div className="alert alert--warn small">Not valid UTF-8; invalid bytes shown as �.</div>
          <pre className="code">{body}</pre>
        </>
      );
      break;
    }
    case "hex":
      body = hexDump(b);
      break;
    default:
      body = b64 ?? "";
  }
  return <pre className="code">{body}</pre>;
}

export function MessagePanel(props: {
  tapeId: number;
  seq: number;
  onClose: () => void;
  onEdit?: (m: Message) => void;
}) {
  const { data: m, error } = useQuery({
    queryKey: ["message", props.tapeId, props.seq],
    queryFn: () => api.tapes.message(props.tapeId, props.seq),
  });
  const [tab, setTab] = useState<Tab | null>(null);
  const [part, setPart] = useState<"value" | "key">("value");
  const effective: Tab = tab ?? (m?.value_json ? "json" : m?.value_binary ? "hex" : "text");

  return (
    <aside className="msg-panel">
      <div className="msg-panel-head">
        <div>
          <div className="strong">Message #{props.seq.toLocaleString()}</div>
          {m && (
            <div className="small muted mono">
              {m.topic} · p{m.partition} · offset {m.offset.toLocaleString()}
            </div>
          )}
        </div>
        <div className="row-inline">
          {m && props.onEdit && (
            <button className="btn btn--sm" onClick={() => props.onEdit!(m)} title="Save an edited copy; this tape is never changed">
              ✎ Edit a copy
            </button>
          )}
          <button className="btn btn--sm btn--ghost" onClick={props.onClose} aria-label="Close">
            ✕
          </button>
        </div>
      </div>
      {error && <div className="alert alert--error">{error.message}</div>}
      {m && (
        <div className="msg-panel-body">
          <dl className="kv small">
            <dt>Timestamp</dt>
            <dd>
              {formatTime(m.timestamp_ms)} <span className="muted mono">({m.timestamp_ms})</span>
            </dd>
            <dt>Key</dt>
            <dd className="mono">{m.key_null ? <span className="muted">null</span> : m.key_preview || <span className="muted">empty</span>}</dd>
            <dt>Value size</dt>
            <dd>{m.value_null ? "null (tombstone)" : formatBytes(m.value_size)}</dd>
          </dl>
          <div className="row-inline">
            <div className="segmented segmented--plain">
              {(["value", "key"] as const).map((p) => (
                <button key={p} className={part === p ? "active" : ""} onClick={() => setPart(p)}>
                  {p}
                </button>
              ))}
            </div>
          </div>
          <div className="tabs">
            {(["json", "text", "hex", "base64", "headers"] as Tab[]).map((t) => (
              <button key={t} className={`tab ${effective === t ? "tab--active" : ""}`} onClick={() => setTab(t)}>
                {t === "json" ? "JSON" : t === "base64" ? "Base64" : t[0].toUpperCase() + t.slice(1)}
                {t === "headers" && ` (${m.headers.length})`}
              </button>
            ))}
          </div>
          {effective === "headers" ? (
            m.headers.length === 0 ? (
              <div className="muted small">No headers.</div>
            ) : (
              <table className="table table--compact">
                <tbody>
                  {m.headers.map((h, i) => {
                    const b = b64ToBytes(h.value);
                    const t = b && utf8(b);
                    return (
                      <tr key={i}>
                        <td className="mono strong">{h.key}</td>
                        <td className="mono small" style={{ wordBreak: "break-all" }}>
                          {b === null ? <span className="muted">null</span> : t!.valid ? t!.text : hexDump(b)}
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            )
          ) : (
            <Bytes b64={part === "value" ? m.value : m.key} tab={effective} />
          )}
        </div>
      )}
    </aside>
  );
}
