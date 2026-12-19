import { useEffect, useMemo, useState } from "react";
import { useNavigate } from "react-router";
import { useMutation, useQuery } from "@tanstack/react-query";
import { api, ApiError, type StartMode, type TopicInfo } from "../api";
import { EnvBadge } from "../components/EnvBadge";
import { Field } from "../components/Field";
import {
  buildRecordParams,
  defaultTapeName,
  describeRecording,
  emptyRecordForm,
  validateRecordForm,
  type DurationUnit,
  type RecordForm,
} from "./form";

function useDebounced<T>(value: T, ms: number): T {
  const [v, setV] = useState(value);
  useEffect(() => {
    const t = setTimeout(() => setV(value), ms);
    return () => clearTimeout(t);
  }, [value, ms]);
  return v;
}

function TopicPicker({
  topics,
  selected,
  onChange,
}: {
  topics: TopicInfo[];
  selected: string[];
  onChange: (t: string[]) => void;
}) {
  const [q, setQ] = useState("");
  const shown = useMemo(() => topics.filter((t) => t.name.toLowerCase().includes(q.toLowerCase())), [topics, q]);
  const sel = new Set(selected);
  const toggle = (name: string) => onChange(sel.has(name) ? selected.filter((s) => s !== name) : [...selected, name]);
  return (
    <div className="picker">
      <div className="picker-bar">
        <input placeholder={`Search ${topics.length} topics…`} value={q} onChange={(e) => setQ(e.target.value)} />
        <button
          type="button"
          className="btn btn--sm btn--ghost"
          onClick={() => onChange([...new Set([...selected, ...shown.map((t) => t.name)])])}
          disabled={shown.length === 0}
        >
          Select shown
        </button>
        <button type="button" className="btn btn--sm btn--ghost" onClick={() => onChange([])} disabled={selected.length === 0}>
          Clear
        </button>
      </div>
      <div className="picker-list">
        {shown.length === 0 && <div className="muted small picker-empty">No topics match.</div>}
        {shown.map((t) => (
          <label key={t.name} className={`picker-row ${sel.has(t.name) ? "picker-row--on" : ""}`}>
            <input type="checkbox" checked={sel.has(t.name)} onChange={() => toggle(t.name)} />
            <span className="mono">{t.name}</span>
            <span className="muted small">{t.partitions} partitions</span>
          </label>
        ))}
      </div>
      {selected.length > 0 && <div className="small muted">{selected.length} selected</div>}
    </div>
  );
}

function RegexPreview({ connectionId, regex }: { connectionId: number; regex: string }) {
  const debounced = useDebounced(regex, 300);
  let valid = true;
  try {
    new RegExp(debounced);
  } catch {
    valid = false;
  }
  const { data, isFetching, error } = useQuery({
    queryKey: ["topics", connectionId, "regex", debounced],
    queryFn: () => api.connections.topics(connectionId, debounced, true),
    enabled: !!debounced && valid,
  });
  if (!debounced || !valid) return null;
  if (error) return <div className="field-error">{error.message}</div>;
  if (!data) return <div className="small muted">{isFetching ? "Matching…" : ""}</div>;
  return (
    <div className="small">
      <span className={data.length ? "ok-text" : "bad-text"}>
        {data.length} topic{data.length === 1 ? "" : "s"} match now
      </span>
      {data.length > 0 && (
        <div className="topic-chips">
          {data.slice(0, 40).map((t) => (
            <code key={t.name}>{t.name}</code>
          ))}
          {data.length > 40 && <span className="muted">+{data.length - 40} more</span>}
        </div>
      )}
      <div className="muted">The regex is resolved when the recording starts.</div>
    </div>
  );
}

export function RecordPage() {
  const navigate = useNavigate();
  const [f, setF] = useState<RecordForm>(emptyRecordForm);
  const [nameTouched, setNameTouched] = useState(false);
  const [showErrors, setShowErrors] = useState(false);
  const set = <K extends keyof RecordForm>(k: K, v: RecordForm[K]) => setF((p) => ({ ...p, [k]: v }));

  const conns = useQuery({ queryKey: ["connections"], queryFn: api.connections.list });
  const conn = conns.data?.find((c) => c.id === f.connectionId) ?? null;
  const topics = useQuery({
    queryKey: ["topics", f.connectionId],
    queryFn: () => api.connections.topics(f.connectionId!),
    enabled: !!f.connectionId,
  });

  // Pick the only connection automatically; keep the default name in sync until edited.
  useEffect(() => {
    if (!f.connectionId && conns.data?.length === 1) set("connectionId", conns.data[0].id);
  }, [conns.data, f.connectionId]);
  useEffect(() => {
    if (conn && !nameTouched) set("name", defaultTapeName(conn.name));
  }, [conn, nameTouched]);

  const errs = validateRecordForm(f);
  const err = (k: keyof typeof errs) => (showErrors ? errs[k] : undefined);
  const start = useMutation({
    mutationFn: () => api.jobs.record(buildRecordParams(f)),
    onSuccess: (job) => navigate(`/jobs/${job.id}`),
  });

  const submit = (e: React.FormEvent) => {
    e.preventDefault();
    setShowErrors(true);
    if (Object.keys(errs).length === 0) start.mutate();
  };

  const startModes: { v: StartMode; label: string; hint: string }[] = [
    { v: "latest", label: "Latest", hint: "Only messages produced after you press Start" },
    { v: "earliest", label: "Earliest", hint: "Everything still retained in the topics" },
    { v: "timestamp", label: "From time", hint: "First message at or after a point in time" },
  ];

  return (
    <div className="page page--narrow">
      <div className="page-head">
        <div>
          <h1>Record a tape</h1>
          <p className="muted">
            Copies messages from Kafka into a tape. Reads partitions directly: no consumer group, no committed offsets.
          </p>
        </div>
      </div>

      {conns.data && conns.data.length === 0 ? (
        <div className="empty">
          <p>Add a connection first.</p>
          <button className="btn btn--primary" onClick={() => navigate("/connections")}>
            Go to Connections
          </button>
        </div>
      ) : (
        <form className="card-form" onSubmit={submit}>
          <section className="card">
            <h2 className="card-title">1. Source</h2>
            <Field label="Connection" error={err("connectionId")}>
              <div className="row-inline">
                <select
                  value={f.connectionId ?? ""}
                  onChange={(e) => setF((p) => ({ ...p, connectionId: Number(e.target.value) || null, topics: [] }))}
                >
                  <option value="">Choose…</option>
                  {conns.data?.map((c) => (
                    <option key={c.id} value={c.id}>
                      {c.name} ({c.environment})
                    </option>
                  ))}
                </select>
                {conn && <EnvBadge env={conn.environment} />}
              </div>
            </Field>

            {f.connectionId && (
              <Field label="Topics" group error={err("topics") ?? err("regex")}>
                <div className="segmented">
                  <button type="button" className={f.topicMode === "pick" ? "active" : ""} onClick={() => set("topicMode", "pick")}>
                    Pick topics
                  </button>
                  <button type="button" className={f.topicMode === "regex" ? "active" : ""} onClick={() => set("topicMode", "regex")}>
                    Regex
                  </button>
                </div>
                {topics.isLoading && <div className="muted small">Loading topics…</div>}
                {topics.error && <div className="alert alert--error">{topics.error.message}</div>}
                {topics.data &&
                  (f.topicMode === "pick" ? (
                    <TopicPicker topics={topics.data} selected={f.topics} onChange={(t) => set("topics", t)} />
                  ) : (
                    <>
                      <input
                        className="mono"
                        value={f.regex}
                        placeholder="^gw\.(orders|quotes)$"
                        onChange={(e) => set("regex", e.target.value)}
                      />
                      <RegexPreview connectionId={f.connectionId} regex={f.regex} />
                    </>
                  ))}
              </Field>
            )}
          </section>

          <section className="card">
            <h2 className="card-title">2. Start</h2>
            <div className="choice-row">
              {startModes.map((m) => (
                <label key={m.v} className={`choice ${f.start === m.v ? "choice--on" : ""}`}>
                  <input type="radio" name="start" checked={f.start === m.v} onChange={() => set("start", m.v)} />
                  <span className="choice-label">{m.label}</span>
                  <span className="choice-hint">{m.hint}</span>
                </label>
              ))}
            </div>
            {f.start === "timestamp" && (
              <Field label="Start time (your local time)" error={err("from")}>
                <input type="datetime-local" value={f.from} onChange={(e) => set("from", e.target.value)} />
              </Field>
            )}
          </section>

          <section className="card">
            <h2 className="card-title">3. Stop when…</h2>
            <p className="small muted">Pick any combination; the first one reached ends the recording. With none, it runs until you press Stop.</p>
            <div className="stops">
              <label className={`check ${f.start === "latest" ? "check--disabled" : ""}`}>
                <input
                  type="checkbox"
                  checked={f.stopAtEnd}
                  disabled={f.start === "latest"}
                  onChange={(e) => set("stopAtEnd", e.target.checked)}
                />
                the current end of every partition is reached (end offsets as of start)
              </label>
              {err("stopAtEnd") && <span className="field-error">{err("stopAtEnd")}</span>}

              <label className="check">
                <input type="checkbox" checked={f.stopAtTime} onChange={(e) => set("stopAtTime", e.target.checked)} />
                messages reach a time
              </label>
              {f.stopAtTime && (
                <Field label="End time (exclusive, your local time)" error={err("to")}>
                  <input type="datetime-local" value={f.to} onChange={(e) => set("to", e.target.value)} />
                </Field>
              )}

              <label className="check">
                <input type="checkbox" checked={f.stopAtCount} onChange={(e) => set("stopAtCount", e.target.checked)} />
                a number of messages is recorded
              </label>
              {f.stopAtCount && (
                <Field label="Messages" error={err("count")}>
                  <input type="number" min={1} step={1} value={f.count} onChange={(e) => set("count", e.target.value)} placeholder="10000" />
                </Field>
              )}

              <label className="check">
                <input type="checkbox" checked={f.stopAfterDuration} onChange={(e) => set("stopAfterDuration", e.target.checked)} />
                some time has passed
              </label>
              {f.stopAfterDuration && (
                <Field label="Duration" error={err("duration")}>
                  <div className="row-inline">
                    <input type="number" min={0} step="any" value={f.duration} onChange={(e) => set("duration", e.target.value)} placeholder="5" />
                    <select value={f.durationUnit} onChange={(e) => set("durationUnit", e.target.value as DurationUnit)}>
                      <option value="s">seconds</option>
                      <option value="m">minutes</option>
                      <option value="h">hours</option>
                    </select>
                  </div>
                </Field>
              )}
            </div>
          </section>

          <section className="card">
            <h2 className="card-title">4. Tape</h2>
            <Field label="Name" error={err("name")}>
              <input
                value={f.name}
                onChange={(e) => {
                  setNameTouched(true);
                  set("name", e.target.value);
                }}
              />
            </Field>
            <div className="row2">
              <Field label="Description (optional)">
                <input value={f.description} onChange={(e) => set("description", e.target.value)} />
              </Field>
              <Field label="Tags (comma-separated)">
                <input value={f.tags} onChange={(e) => set("tags", e.target.value)} placeholder="baseline, morning" />
              </Field>
            </div>
          </section>

          <div className="submit-bar">
            <p className="summary-line">{describeRecording(f)}</p>
            {start.error && (
              <div className="alert alert--error">{start.error instanceof ApiError ? start.error.message : String(start.error)}</div>
            )}
            <button type="submit" className="btn btn--primary btn--lg" disabled={start.isPending}>
              {start.isPending ? "Starting…" : "● Start recording"}
            </button>
          </div>
        </form>
      )}
    </div>
  );
}
