import { Fragment, useEffect, useMemo, useState } from "react";
import { Link, useNavigate, useSearchParams } from "react-router";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  api,
  ApiError,
  compressions,
  formatDuration,
  formatNumber,
  formatRange,
  formatTime,
  type Compression,
  type DryRun,
  type DryRunMessage,
  type Partitioning,
  type TimestampMode,
} from "../api";
import { EnvBadge } from "../components/EnvBadge";
import { Field } from "../components/Field";
import { b64ToBytes, hexDump, prettyJSON, utf8 } from "../tapes/browse";
import {
  buildPlayParams,
  describePlay,
  emptyPlayForm,
  speedPresets,
  targetOf,
  targetState,
  validatePlayForm,
  type LoopMode,
  type PlayForm,
} from "./form";

function Choice<T extends string>({
  name,
  value,
  current,
  label,
  hint,
  onPick,
}: {
  name: string;
  value: T;
  current: T;
  label: string;
  hint: string;
  onPick: (v: T) => void;
}) {
  return (
    <label className={`choice ${current === value ? "choice--on" : ""}`}>
      <input type="radio" name={name} checked={current === value} onChange={() => onPick(value)} />
      <span className="choice-label">{label}</span>
      <span className="choice-hint">{hint}</span>
    </label>
  );
}

/** Short one-line rendering of a payload for the dry-run table. */
function previewBytes(b64: string | null): { text: string; cls: string } {
  const b = b64ToBytes(b64);
  if (b === null) return { text: "null", cls: "muted" };
  if (b.length === 0) return { text: "(empty)", cls: "muted" };
  const { text, valid } = utf8(b);
  if (valid) return { text: text.replace(/\s+/g, " ").slice(0, 160), cls: "mono" };
  return { text: `${b.length} bytes: ${hexDump(b.slice(0, 24)).split("\n")[0]}`, cls: "mono muted" };
}

function fullBytes(b64: string | null): string {
  const b = b64ToBytes(b64);
  if (b === null) return "null";
  return prettyJSON(b) ?? (utf8(b).valid ? utf8(b).text : hexDump(b));
}

function DryRunTable({ dr }: { dr: DryRun }) {
  const [open, setOpen] = useState<number | null>(null);
  if (dr.messages.length === 0) return <div className="muted small">The source has no messages.</div>;
  return (
    <div className="table-wrap">
      <table className="table table--tight dryrun">
        <thead>
          <tr>
            <th className="num">Sends at</th>
            <th>Loop</th>
            <th>Topic [partition]</th>
            <th>Timestamp</th>
            <th>Key</th>
            <th>Value</th>
            <th className="num">Headers</th>
          </tr>
        </thead>
        <tbody>
          {dr.messages.map((m: DryRunMessage, i) => {
            const k = previewBytes(m.key);
            const v = previewBytes(m.value);
            return (
              <Fragment key={i}>
                <tr className="row-link" onClick={() => setOpen(open === i ? null : i)} title="Show the full record">
                  <td className="num mono nowrap">+{formatDuration(m.send_offset_ms).replace(/^0s$/, `${Math.round(m.send_offset_ms)} ms`)}</td>
                  <td className="num">{m.loop}</td>
                  <td className="mono">
                    {m.topic} [{m.partition ?? "any"}]
                    {m.topic !== m.source_topic && <div className="muted small">from {m.source_topic}</div>}
                  </td>
                  <td className="small">{formatTime(m.timestamp_ms)}.{String(m.timestamp_ms % 1000).padStart(3, "0")}</td>
                  <td className={`small ${k.cls}`}>{k.text}</td>
                  <td className={`small ellipsis ${v.cls}`}>{v.text}</td>
                  <td className="num">{m.headers?.length ?? 0}</td>
                </tr>
                {open === i && (
                  <tr className="dryrun-detail">
                    <td colSpan={7}>
                      <div className="row2 row2--top">
                        <div>
                          <div className="field-label">Value</div>
                          <pre className="code-block">{fullBytes(m.value)}</pre>
                        </div>
                        <div>
                          <div className="field-label">Key</div>
                          <pre className="code-block">{fullBytes(m.key)}</pre>
                          <div className="field-label">Headers</div>
                          {m.headers?.length ? (
                            <pre className="code-block">{m.headers.map((h) => `${h.key}: ${fullBytes(h.value)}`).join("\n")}</pre>
                          ) : (
                            <div className="muted small">none</div>
                          )}
                          <div className="muted small">
                            From tape {m.tape_id}, message #{m.seq} ({m.source_topic} [{m.source_partition}])
                          </div>
                        </div>
                      </div>
                    </td>
                  </tr>
                )}
              </Fragment>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

export function PlayPage() {
  const navigate = useNavigate();
  const qc = useQueryClient();
  const [params] = useSearchParams();
  const [f, setF] = useState<PlayForm>(() => {
    const tape = Number(params.get("tape"));
    const mix = Number(params.get("mixtape"));
    if (mix) return { ...emptyPlayForm, sourceKind: "mixtape", sourceId: mix };
    return { ...emptyPlayForm, sourceId: tape || null };
  });
  const [showErrors, setShowErrors] = useState(false);
  const [dry, setDry] = useState<DryRun | null>(null);
  const set = <K extends keyof PlayForm>(k: K, v: PlayForm[K]) => {
    setF((p) => ({ ...p, [k]: v }));
    setDry(null); // a preview of other settings would mislead
  };

  const conns = useQuery({ queryKey: ["connections"], queryFn: api.connections.list });
  const tapes = useQuery({ queryKey: ["tapes"], queryFn: () => api.tapes.list() });
  const mixtapes = useQuery({ queryKey: ["mixtapes"], queryFn: api.mixtapes.list });
  const conn = conns.data?.find((c) => c.id === f.connectionId) ?? null;
  const source = useQuery({
    queryKey: ["play-source", f.sourceKind, f.sourceId],
    queryFn: () => api.jobs.playSource(f.sourceKind === "tape" ? { tape_id: f.sourceId! } : { mixtape_id: f.sourceId! }),
    enabled: !!f.sourceId,
  });
  const targets = useQuery({
    queryKey: ["topics", f.connectionId],
    queryFn: () => api.connections.topics(f.connectionId!),
    enabled: !!conn && conn.environment !== "prod",
  });

  const playable = useMemo(() => (tapes.data ?? []).filter((t) => t.status === "complete" || t.status === "incomplete"), [tapes.data]);
  const usable = (conns.data ?? []).filter((c) => c.environment !== "prod");
  useEffect(() => {
    if (!f.connectionId && usable.length === 1) setF((p) => ({ ...p, connectionId: usable[0].id }));
  }, [usable.length, f.connectionId]);

  const errs = validatePlayForm(f);
  const err = (k: keyof typeof errs) => (showErrors ? errs[k] : undefined);
  const ready = Object.keys(errs).length === 0;

  // The server re-checks the target; refresh the table's view of it too.
  const refreshTargets = () => qc.invalidateQueries({ queryKey: ["topics", f.connectionId] });
  const dryRun = useMutation({
    mutationFn: () => api.jobs.dryRun(buildPlayParams(f), 20),
    onSuccess: setDry,
    onSettled: refreshTargets,
  });
  const start = useMutation({
    mutationFn: () => api.jobs.play(buildPlayParams(f)),
    onSuccess: (job) => navigate(`/jobs/${job.id}`),
    onError: refreshTargets,
  });
  const submit = (e: React.FormEvent) => {
    e.preventDefault();
    setShowErrors(true);
    if (ready) start.mutate();
  };

  const src = source.data;
  const loopModes: { v: LoopMode; label: string; hint: string }[] = [
    { v: "once", label: "Once", hint: "Play the source one time" },
    { v: "times", label: "Several times", hint: "Repeat it N times in a row" },
    { v: "forever", label: "Until stopped", hint: "Repeat until you press Stop" },
  ];
  const parts: { v: Partitioning; label: string; hint: string }[] = [
    { v: "keep", label: "Keep partitions", hint: "Same partition number as recorded" },
    { v: "key", label: "Hash by key", hint: "Producer default (murmur2); for topics with other partition counts" },
  ];
  const stamps: { v: TimestampMode; label: string; hint: string }[] = [
    { v: "original", label: "Original", hint: "As recorded" },
    { v: "shift", label: "Shift to now", hint: "First message = now, recorded gaps kept" },
    { v: "send_time", label: "Send time", hint: "Each record stamped when it is sent" },
  ];

  if (conns.data && usable.length === 0) {
    return (
      <div className="page page--narrow">
        <h1>Play</h1>
        <div className="empty">
          <p>Add a non-prod connection to play to. Prod connections are record-only.</p>
          <button className="btn btn--primary" onClick={() => navigate("/connections")}>
            Go to Connections
          </button>
        </div>
      </div>
    );
  }

  return (
    <div className="page page--narrow">
      <div className="page-head">
        <div>
          <h1>Play</h1>
          <p className="muted">Replays a tape or mixtape into a cluster, merging all topics by original timestamp.</p>
        </div>
      </div>

      {conn && (
        <div className={`target-banner target-banner--${conn.environment}`}>
          <span className="target-banner-label">Target</span>
          <strong>{conn.name}</strong>
          <EnvBadge env={conn.environment} large />
          <span className="mono small muted">{conn.bootstrap_servers.join(", ")}</span>
        </div>
      )}

      <form className="card-form" onSubmit={submit}>
        <section className="card">
          <h2 className="card-title">1. What to play</h2>
          <div className="segmented segmented--nocase">
            {(["tape", "mixtape"] as const).map((k) => (
              <button
                key={k}
                type="button"
                className={f.sourceKind === k ? "active" : ""}
                onClick={() => setF((p) => ({ ...p, sourceKind: k, sourceId: null, topicMap: {} }))}
              >
                {k === "tape" ? "Tape" : "Mixtape"}
              </button>
            ))}
          </div>
          <Field label={f.sourceKind === "tape" ? "Tape" : "Mixtape"} error={err("source")}>
            <select
              value={f.sourceId ?? ""}
              onChange={(e) => {
                setF((p) => ({ ...p, sourceId: Number(e.target.value) || null, topicMap: {} }));
                setDry(null);
              }}
            >
              <option value="">Choose…</option>
              {f.sourceKind === "tape"
                ? playable.map((t) => (
                    <option key={t.id} value={t.id}>
                      {t.name} ({formatNumber(t.record_count)} messages{t.status === "incomplete" ? ", incomplete" : ""})
                    </option>
                  ))
                : mixtapes.data?.map((m) => (
                    <option key={m.id} value={m.id}>
                      {m.name}
                    </option>
                  ))}
            </select>
          </Field>
          {source.error && <div className="alert alert--error">{source.error.message}</div>}
          {src && (
            <div className="source-facts small">
              <span>
                <strong>{formatNumber(src.count)}</strong> messages
              </span>
              <span>
                {src.topics.length} topic{src.topics.length === 1 ? "" : "s"}
              </span>
              {src.count > 0 && (
                <span>
                  {formatRange(src.ts_min_ms, src.ts_max_ms).join(", ")} ({formatDuration(src.ts_max_ms - src.ts_min_ms)} of traffic)
                </span>
              )}
              <Link to={src.kind === "tape" ? `/tapes/${src.ref.tape_id}` : `/mixtapes/${src.ref.mixtape_id}`}>browse →</Link>
            </div>
          )}
        </section>

        <section className="card">
          <h2 className="card-title">2. Where</h2>
          <Field label="Target connection" error={err("connection")}>
            <div className="row-inline">
              <select
                value={f.connectionId ?? ""}
                onChange={(e) => {
                  set("connectionId", Number(e.target.value) || null);
                }}
              >
                <option value="">Choose…</option>
                {conns.data?.map((c) => (
                  <option key={c.id} value={c.id} disabled={c.environment === "prod"}>
                    {c.name} ({c.environment}
                    {c.environment === "prod" ? ", record-only" : ""})
                  </option>
                ))}
              </select>
              {conn && <EnvBadge env={conn.environment} large />}
            </div>
          </Field>

          {src && src.topics.length > 0 && (
            <Field label="Topic mapping" group error={err("topicMap")} hint="Leave a target empty to keep the source topic name.">
              {targets.error && <div className="alert alert--error">Could not list target topics: {targets.error.message}</div>}
              <table className="table table--plain table--tight mapping">
                <thead>
                  <tr>
                    <th>Source topic</th>
                    <th className="num">Messages</th>
                    <th className="num" title="Highest source partition used + 1">Partitions</th>
                    <th />
                    <th>Target topic</th>
                    <th>On target</th>
                  </tr>
                </thead>
                <tbody>
                  {src.topics.map((t) => {
                    const st = targetState(f, t, targets.data);
                    return (
                      <tr key={t.topic}>
                        <td className="mono">{t.topic}</td>
                        <td className="num">{formatNumber(t.count)}</td>
                        <td className="num">{t.partitions}</td>
                        <td className="muted">→</td>
                        <td>
                          <input
                            className="mono"
                            list="target-topics"
                            placeholder={t.topic}
                            value={f.topicMap[t.topic] ?? ""}
                            onChange={(e) => set("topicMap", { ...f.topicMap, [t.topic]: e.target.value })}
                          />
                        </td>
                        <td className={`small target-state target-state--${st.kind}`}>
                          {st.kind === "unknown" ? (targets.isFetching ? "checking…" : "") : st.text}
                          {st.kind === "few" && f.partitioning === "keep" && (
                            <button type="button" className="link-btn" onClick={() => set("partitioning", "key")}>
                              hash by key
                            </button>
                          )}
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
              <datalist id="target-topics">
                {targets.data?.map((t) => (
                  <option key={t.name} value={t.name} />
                ))}
              </datalist>
              {src.topics.some((t) => targetOf(f, t.topic) !== t.topic) && (
                <div className="small muted">
                  {src.topics.filter((t) => targetOf(f, t.topic) !== t.topic).length} topic(s) renamed.
                </div>
              )}
            </Field>
          )}
        </section>

        <section className="card">
          <h2 className="card-title">3. How</h2>
          <Field label="Speed" group error={err("speed")}>
            <div className="row-inline">
              <div className="segmented segmented--nocase">
                {speedPresets.map((s) => (
                  <button key={s} type="button" className={f.speed === s ? "active" : ""} onClick={() => set("speed", s)}>
                    {s === "max" ? "Max" : s === "custom" ? "Custom" : `${s}×`}
                  </button>
                ))}
              </div>
              {f.speed === "custom" && (
                <input
                  className="input-sm"
                  value={f.customSpeed}
                  placeholder="e.g. 0.5 or 25"
                  onChange={(e) => set("customSpeed", e.target.value)}
                />
              )}
            </div>
            <span className="field-hint">
              {f.speed === "max"
                ? "No waiting: messages go out as fast as the target accepts them, still in timestamp order."
                : "Keeps the recorded gaps between messages, divided by the speed."}
            </span>
          </Field>

          <div className="field">
            <span className="field-label">Repeat</span>
            <div className="choice-row">
              {loopModes.map((m) => (
                <Choice key={m.v} name="loop" value={m.v} current={f.loopMode} label={m.label} hint={m.hint} onPick={(v) => set("loopMode", v)} />
              ))}
            </div>
          </div>
          {f.loopMode !== "once" && (
            <div className="row2">
              {f.loopMode === "times" ? (
                <Field label="Times" error={err("loops")}>
                  <input type="number" min={1} step={1} value={f.loops} onChange={(e) => set("loops", e.target.value)} />
                </Field>
              ) : (
                <div />
              )}
              <Field label="Pause between loops (seconds of recorded time)" error={err("loopGap")}>
                <input type="number" min={0} step="any" value={f.loopGapS} onChange={(e) => set("loopGapS", e.target.value)} />
              </Field>
            </div>
          )}

          <div className="field">
            <span className="field-label">Partitions</span>
            <div className="choice-row choice-row--2">
              {parts.map((m) => (
                <Choice key={m.v} name="part" value={m.v} current={f.partitioning} label={m.label} hint={m.hint} onPick={(v) => set("partitioning", v)} />
              ))}
            </div>
          </div>

          <div className="field">
            <span className="field-label">Timestamps</span>
            <div className="choice-row">
              {stamps.map((m) => (
                <Choice key={m.v} name="ts" value={m.v} current={f.timestamps} label={m.label} hint={m.hint} onPick={(v) => set("timestamps", v)} />
              ))}
            </div>
          </div>

          <details className="advanced">
            <summary>Advanced</summary>
            <Field label="Compression" hint="Compression of produced batches. lz4 is fast and widely supported.">
              <select value={f.compression} onChange={(e) => set("compression", e.target.value as Compression)}>
                {compressions.map((c) => (
                  <option key={c} value={c}>
                    {c}
                  </option>
                ))}
              </select>
            </Field>
          </details>
        </section>

        <section className="card">
          <div className="row-inline row-between">
            <h2 className="card-title">Dry run</h2>
            <button
              type="button"
              className="btn"
              disabled={!ready || dryRun.isPending}
              onClick={() => {
                setShowErrors(true);
                if (ready) dryRun.mutate();
              }}
            >
              {dryRun.isPending ? "Preparing…" : dry ? "Run again" : "Show the first 20 records"}
            </button>
          </div>
          <p className="small muted">Shows records exactly as they would be sent (topic, partition, timestamp, key, value, headers). Nothing is sent.</p>
          {dryRun.error && <div className="alert alert--error">{dryRun.error.message}</div>}
          {dry && (
            <>
              {dry.preflight.topics
                .filter((t) => t.problem)
                .map((t) => (
                  <div key={t.source} className="alert alert--error">
                    {t.problem}
                  </div>
                ))}
              {dry.preflight.warnings?.map((w) => (
                <div key={w} className="alert alert--warn">
                  {w}
                </div>
              ))}
              {dry.preflight.ok && <div className="small ok-text">All target topics exist and can take these records.</div>}
              <DryRunTable dr={dry} />
            </>
          )}
        </section>

        <div className="submit-bar">
          <p className="summary-line">{describePlay(f, src, conn?.name)}</p>
          {start.error && (
            <div className="alert alert--error">{start.error instanceof ApiError ? start.error.message : String(start.error)}</div>
          )}
          <div className="row-inline">
            <button type="submit" className="btn btn--primary btn--lg" disabled={start.isPending}>
              {start.isPending ? "Starting…" : "▶ Play"}
            </button>
            {conn && (
              <span className="row-inline small">
                to <strong>{conn.name}</strong> <EnvBadge env={conn.environment} />
              </span>
            )}
          </div>
        </div>
      </form>
    </div>
  );
}
