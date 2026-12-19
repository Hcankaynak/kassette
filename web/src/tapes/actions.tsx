import { useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { api, ApiError, type Tape } from "../api";

export function useTapeActions(onDeleted?: () => void) {
  const qc = useQueryClient();
  const refresh = () => {
    qc.invalidateQueries({ queryKey: ["tapes"] });
    qc.invalidateQueries({ queryKey: ["tape"] });
    qc.invalidateQueries({ queryKey: ["mixtapes"] });
  };
  const remove = useMutation({
    mutationFn: async (t: Tape) => {
      if (!confirm(`Delete tape "${t.name}" and its ${t.record_count.toLocaleString()} messages? This cannot be undone.`)) return false;
      try {
        await api.tapes.remove(t.id);
      } catch (e) {
        if (!(e instanceof ApiError && e.code === "in_use")) throw e;
        if (!confirm(`${e.message}.\n\nDelete anyway? Those mixtapes lose the messages from this tape (a mixtape left empty is deleted).`)) return false;
        await api.tapes.remove(t.id, true);
      }
      return true;
    },
    onSuccess: (deleted) => {
      if (!deleted) return;
      refresh();
      onDeleted?.();
    },
  });
  const duplicate = useMutation({
    mutationFn: (t: Tape) => api.tapes.duplicate(t.id),
    onSuccess: refresh,
  });
  return { remove, duplicate };
}

export function TapeEditDrawer(props: { tape: Tape; onClose: () => void }) {
  const qc = useQueryClient();
  const [name, setName] = useState(props.tape.name);
  const [description, setDescription] = useState(props.tape.description);
  const [tags, setTags] = useState(props.tape.tags.join(", "));
  const save = useMutation({
    mutationFn: () =>
      api.tapes.update(props.tape.id, {
        name,
        description,
        tags: tags.split(",").map((t) => t.trim()).filter(Boolean),
      }),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["tapes"] });
      qc.invalidateQueries({ queryKey: ["tape", props.tape.id] });
      props.onClose();
    },
  });
  const fieldErr = save.error instanceof ApiError ? save.error.field : undefined;
  return (
    <div className="drawer-backdrop" onClick={props.onClose}>
      <div className="drawer" onClick={(e) => e.stopPropagation()}>
        <div className="drawer-head">
          <h2>Edit tape details</h2>
          <button className="btn btn--ghost" onClick={props.onClose} aria-label="Close">
            ✕
          </button>
        </div>
        <form
          className="drawer-body"
          id="tape-edit"
          onSubmit={(e) => {
            e.preventDefault();
            save.mutate();
          }}
        >
          <p className="small muted">Only the name, description and tags change. Recorded messages are never modified.</p>
          <label className={`field ${fieldErr === "name" ? "field--error" : ""}`}>
            <span className="field-label">Name</span>
            <input autoFocus value={name} onChange={(e) => setName(e.target.value)} />
          </label>
          <label className="field">
            <span className="field-label">Description</span>
            <textarea rows={3} value={description} onChange={(e) => setDescription(e.target.value)} />
          </label>
          <label className="field">
            <span className="field-label">Tags</span>
            <input value={tags} onChange={(e) => setTags(e.target.value)} placeholder="comma, separated" />
          </label>
          {save.error && <div className="alert alert--error">{save.error.message}</div>}
        </form>
        <div className="drawer-foot">
          <button className="btn btn--primary" type="submit" form="tape-edit" disabled={save.isPending}>
            {save.isPending ? "Saving…" : "Save"}
          </button>
          <button className="btn" onClick={props.onClose}>
            Cancel
          </button>
        </div>
      </div>
    </div>
  );
}
