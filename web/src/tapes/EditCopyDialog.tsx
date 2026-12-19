import { useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { api, type Message, type Tape } from "../api";
import { b64ToBytes, bytesToB64, isJSON, parseHex, prettyJSON, reformatJSON, textToBytes, utf8 } from "./browse";

type Mode = "text" | "hex" | "null";

interface BytesField {
  mode: Mode;
  text: string;
  compact: boolean; // save valid JSON in compact form
}

function initField(b64: string | null): BytesField {
  const b = b64ToBytes(b64);
  if (b === null) return { mode: "null", text: "", compact: false };
  const t = utf8(b);
  if (t.valid) {
    const pretty = prettyJSON(b);
    // Edit JSON pretty-printed; save compact when the original was compact.
    if (pretty !== null) return { mode: "text", text: pretty, compact: reformatJSON(t.text, 0) === t.text };
    return { mode: "text", text: t.text, compact: false };
  }
  return { mode: "hex", text: Array.from(b, (x) => x.toString(16).padStart(2, "0")).join(" "), compact: false };
}

// encodeField returns base64 (or null) and an error message.
function encodeField(f: BytesField): [string | null, string] {
  if (f.mode === "null") return [null, ""];
  if (f.mode === "text") {
    const text = f.compact && isJSON(f.text) ? reformatJSON(f.text, 0) : f.text;
    return [bytesToB64(textToBytes(text)), ""];
  }
  const b = parseHex(f.text);
  return b ? [bytesToB64(b), ""] : [null, "Invalid hex: use pairs of 0-9 / a-f"];
}

function BytesEditor(props: { label: string; field: BytesField; onChange: (f: BytesField) => void; rows: number; error: string }) {
  const { field } = props;
  const json = field.mode === "text" && isJSON(field.text);
  return (
    <div className={`field ${props.error ? "field--error" : ""}`}>
      <div className="row-inline" style={{ justifyContent: "space-between" }}>
        <span className="field-label">{props.label}</span>
        <div className="segmented segmented--plain">
          {(["text", "hex", "null"] as Mode[]).map((m) => (
            <button key={m} className={field.mode === m ? "active" : ""} onClick={() => props.onChange({ ...field, mode: m })} type="button">
              {m}
            </button>
          ))}
        </div>
      </div>
      {field.mode !== "null" ? (
        <textarea className="mono" rows={props.rows} value={field.text} onChange={(e) => props.onChange({ ...field, text: e.target.value })} spellCheck={false} />
      ) : (
        <div className="muted small">The {props.label.toLowerCase()} will be null{props.label === "Value" ? " (a tombstone)" : ""}.</div>
      )}
      {props.error ? (
        <span className="field-error">{props.error}</span>
      ) : (
        field.mode === "text" &&
        field.text.trim() !== "" && (
          <div className="row-inline field-hint">
            <span>{json ? "Valid JSON ✓" : "Plain text (not JSON)"}</span>
            {json && (
              <label className="check small">
                <input type="checkbox" checked={field.compact} onChange={(e) => props.onChange({ ...field, compact: e.target.checked })} />
                save compact (no whitespace)
              </label>
            )}
          </div>
        )
      )}
    </div>
  );
}

export function EditCopyDialog(props: { tape: Tape; message: Message; onClose: () => void; onSaved: (tape: Tape, seq: number) => void }) {
  const qc = useQueryClient();
  const [key, setKey] = useState(() => initField(props.message.key));
  const [value, setValue] = useState(() => initField(props.message.value));
  const [headers, setHeaders] = useState(() =>
    props.message.headers.map((h) => {
      const b = b64ToBytes(h.value);
      return { key: h.key, value: b === null ? "" : utf8(b).text, isNull: b === null };
    }),
  );
  const [keyB64, keyErr] = encodeField(key);
  const [valueB64, valueErr] = encodeField(value);
  const save = useMutation({
    mutationFn: () =>
      api.tapes.saveEdit(props.tape.id, props.message.seq, {
        key: keyB64,
        value: valueB64,
        headers: headers.map((h) => ({ key: h.key, value: h.isNull ? null : bytesToB64(textToBytes(h.value)) })),
      }),
    onSuccess: (r) => {
      qc.invalidateQueries({ queryKey: ["tapes"] });
      props.onSaved(r.tape, r.message.seq);
    },
  });
  const target = props.tape.kind === "edited" ? props.tape.name : `${props.tape.name} (edits)`;

  return (
    <div className="drawer-backdrop" onClick={props.onClose}>
      <div className="drawer drawer--wide" onClick={(e) => e.stopPropagation()}>
        <div className="drawer-head">
          <h2>Edit a copy of message #{props.message.seq}</h2>
          <button className="btn btn--ghost" onClick={props.onClose} aria-label="Close">
            ✕
          </button>
        </div>
        <div className="drawer-body">
          <div className="alert alert--info small">
            This tape is never changed. Your edited copy is saved to the tape <strong>{target}</strong>, keeping the original
            topic, partition and timestamp. Add it to a mixtape to replay it next to other messages.
          </div>
          <BytesEditor label="Key" field={key} onChange={setKey} rows={2} error={keyErr} />
          <BytesEditor label="Value" field={value} onChange={setValue} rows={16} error={valueErr} />
          <div className="field">
            <span className="field-label">Headers</span>
            {headers.map((h, i) => (
              <div key={i} className="header-row">
                <input className="mono" placeholder="key" value={h.key} onChange={(e) => setHeaders(headers.map((x, j) => (j === i ? { ...x, key: e.target.value } : x)))} />
                <input
                  className="mono"
                  placeholder={h.isNull ? "null" : "value"}
                  disabled={h.isNull}
                  value={h.value}
                  onChange={(e) => setHeaders(headers.map((x, j) => (j === i ? { ...x, value: e.target.value } : x)))}
                />
                <label className="check small" title="Send a null header value">
                  <input type="checkbox" checked={h.isNull} onChange={(e) => setHeaders(headers.map((x, j) => (j === i ? { ...x, isNull: e.target.checked } : x)))} />
                  null
                </label>
                <button className="btn btn--sm btn--ghost" onClick={() => setHeaders(headers.filter((_, j) => j !== i))} aria-label="Remove header">
                  ✕
                </button>
              </div>
            ))}
            <button className="btn btn--sm" style={{ alignSelf: "flex-start" }} onClick={() => setHeaders([...headers, { key: "", value: "", isNull: false }])}>
              + Add header
            </button>
          </div>
          {save.error && <div className="alert alert--error">{save.error.message}</div>}
        </div>
        <div className="drawer-foot">
          <button className="btn btn--primary" disabled={!!keyErr || !!valueErr || save.isPending} onClick={() => save.mutate()}>
            {save.isPending ? "Saving…" : "Save copy"}
          </button>
          <button className="btn" onClick={props.onClose}>
            Cancel
          </button>
        </div>
      </div>
    </div>
  );
}
