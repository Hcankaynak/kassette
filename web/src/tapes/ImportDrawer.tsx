import { useState } from "react";
import { useNavigate } from "react-router";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { api, ApiError, formatBytes } from "../api";

/** Upload a Parquet file and start an import job. */
export function ImportDrawer(props: { onClose: () => void }) {
  const navigate = useNavigate();
  const qc = useQueryClient();
  const [file, setFile] = useState<File | null>(null);
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [tags, setTags] = useState("");
  const [progress, setProgress] = useState(0);
  const upload = useMutation({
    mutationFn: () => api.tapes.import(file!, { name, description, tags }, setProgress),
    onSuccess: (job) => {
      qc.invalidateQueries({ queryKey: ["tapes"] });
      qc.invalidateQueries({ queryKey: ["jobs"] });
      navigate(`/jobs/${job.id}`);
    },
  });
  const fieldErr = upload.error instanceof ApiError ? upload.error.field : undefined;
  const close = () => !upload.isPending && props.onClose();
  return (
    <div className="drawer-backdrop" onClick={close}>
      <div className="drawer" onClick={(e) => e.stopPropagation()}>
        <div className="drawer-head">
          <h2>Import a tape</h2>
          <button className="btn btn--ghost" onClick={close} aria-label="Close" disabled={upload.isPending}>
            ✕
          </button>
        </div>
        <form
          className="drawer-body"
          id="tape-import"
          onSubmit={(e) => {
            e.preventDefault();
            if (file) upload.mutate();
          }}
        >
          <p className="small muted">
            A Parquet file exported from Kassette (any instance), or written by another tool with the columns <span className="mono">topic</span>,{" "}
            <span className="mono">partition</span>, <span className="mono">timestamp</span>, <span className="mono">key</span>,{" "}
            <span className="mono">value</span> (<span className="mono">offset</span> and <span className="mono">headers</span> are optional).
          </p>
          <label className={`field ${fieldErr === "file" ? "field--error" : ""}`}>
            <span className="field-label">File</span>
            <input
              type="file"
              accept=".parquet,application/vnd.apache.parquet"
              onChange={(e) => {
                setFile(e.target.files?.[0] ?? null);
                upload.reset();
              }}
            />
            {file && <span className="small muted">{formatBytes(file.size)}</span>}
          </label>
          <label className="field">
            <span className="field-label">Name</span>
            <input value={name} onChange={(e) => setName(e.target.value)} placeholder="from the file" />
          </label>
          <label className="field">
            <span className="field-label">Description</span>
            <textarea rows={2} value={description} onChange={(e) => setDescription(e.target.value)} placeholder="from the file" />
          </label>
          <label className="field">
            <span className="field-label">Tags</span>
            <input value={tags} onChange={(e) => setTags(e.target.value)} placeholder="comma, separated (default: from the file)" />
          </label>
          {upload.isPending && (
            <div>
              <div className="small muted">
                Uploading… {Math.round(progress * 100)}%{progress >= 1 ? " — checking the file" : ""}
              </div>
              <div className="bar bar--lg">
                <div className="bar-fill" style={{ width: `${progress * 100}%` }} />
              </div>
            </div>
          )}
          {upload.error && <div className="alert alert--error">{upload.error.message}</div>}
        </form>
        <div className="drawer-foot">
          <button className="btn btn--primary" type="submit" form="tape-import" disabled={!file || upload.isPending}>
            {upload.isPending ? "Uploading…" : "Import"}
          </button>
          <button className="btn" onClick={close} disabled={upload.isPending}>
            Cancel
          </button>
        </div>
      </div>
    </div>
  );
}
