import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { api, formatNumber, type Mixtape, type MixtapePart } from "../api";
import { describeFilter } from "../tapes/browse";

// SaveToMixtapeDialog saves a selection as a new mixtape or appends it to one.
export function SaveToMixtapeDialog(props: { parts: MixtapePart[]; count: number; onClose: () => void; onSaved: (m: Mixtape) => void }) {
  const qc = useQueryClient();
  const mixtapes = useQuery({ queryKey: ["mixtapes"], queryFn: api.mixtapes.list });
  const [mode, setMode] = useState<"new" | "existing">("new");
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [target, setTarget] = useState<number>(0);
  const save = useMutation({
    mutationFn: () =>
      mode === "new" ? api.mixtapes.create({ name, description, parts: props.parts }) : api.mixtapes.addParts(target, props.parts),
    onSuccess: (m) => {
      qc.invalidateQueries({ queryKey: ["mixtapes"] });
      qc.invalidateQueries({ queryKey: ["mixtape", m.id] });
      props.onSaved(m);
    },
  });
  const valid = mode === "new" ? name.trim() !== "" : target > 0;

  return (
    <div className="drawer-backdrop" onClick={props.onClose}>
      <div className="drawer" onClick={(e) => e.stopPropagation()}>
        <div className="drawer-head">
          <h2>Save to mixtape</h2>
          <button className="btn btn--ghost" onClick={props.onClose} aria-label="Close">
            ✕
          </button>
        </div>
        <div className="drawer-body">
          <div className="alert alert--info small">
            {props.parts.length === 1 && props.parts[0].filter.seqs
              ? `${formatNumber(props.count)} selected message${props.count === 1 ? "" : "s"}`
              : `${formatNumber(props.count)} message${props.count === 1 ? "" : "s"}: ${props.parts.map((p) => describeFilter(p.filter)).join("; ")}`}
          </div>
          <div className="segmented segmented--nocase">
            <button className={mode === "new" ? "active seg--dark" : ""} onClick={() => setMode("new")}>
              New mixtape
            </button>
            <button
              className={mode === "existing" ? "active seg--dark" : ""}
              onClick={() => setMode("existing")}
              disabled={!mixtapes.data?.length}
              title={mixtapes.data?.length ? "" : "No mixtapes yet"}
            >
              Add to existing
            </button>
          </div>
          {mode === "new" ? (
            <>
              <label className="field">
                <span className="field-label">Name</span>
                <input autoFocus value={name} onChange={(e) => setName(e.target.value)} placeholder="e.g. Failed payments edge cases" />
              </label>
              <label className="field">
                <span className="field-label">Description</span>
                <textarea rows={3} value={description} onChange={(e) => setDescription(e.target.value)} />
              </label>
            </>
          ) : (
            <label className="field">
              <span className="field-label">Mixtape</span>
              <select value={target} onChange={(e) => setTarget(Number(e.target.value))}>
                <option value={0}>Choose…</option>
                {mixtapes.data?.map((m) => (
                  <option key={m.id} value={m.id}>
                    {m.name} ({formatNumber(m.record_count)} messages)
                  </option>
                ))}
              </select>
              <span className="field-hint">Messages already in the mixtape are not added twice.</span>
            </label>
          )}
          {save.error && <div className="alert alert--error">{save.error.message}</div>}
        </div>
        <div className="drawer-foot">
          <button className="btn btn--primary" disabled={!valid || save.isPending} onClick={() => save.mutate()}>
            {save.isPending ? "Saving…" : mode === "new" ? "Create mixtape" : "Add to mixtape"}
          </button>
          <button className="btn" onClick={props.onClose}>
            Cancel
          </button>
        </div>
      </div>
    </div>
  );
}
