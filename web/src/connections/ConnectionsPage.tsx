import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { api, ApiError, type Connection, type Environment, type Security, type TestResult } from "../api";
import { EnvBadge } from "../components/EnvBadge";
import {
  emptyForm,
  formFromConnection,
  inputFromForm,
  isSasl,
  validateForm,
  type ConnectionForm,
} from "./form";

const environments: Environment[] = ["local", "test", "staging", "prod"];
const securityOptions: { value: Security; label: string }[] = [
  { value: "PLAINTEXT", label: "PLAINTEXT" },
  { value: "SSL", label: "SSL" },
  { value: "SASL_PLAIN", label: "SASL/PLAIN" },
  { value: "SASL_SCRAM_256", label: "SASL/SCRAM-SHA-256" },
  { value: "SASL_SCRAM_512", label: "SASL/SCRAM-SHA-512" },
];
const securityLabel = (s: Security) => securityOptions.find((o) => o.value === s)?.label ?? s;

function TestResultView({ result, error }: { result?: TestResult; error?: Error | null }) {
  if (error) return <div className="alert alert--error">{error.message}</div>;
  if (!result) return null;
  return (
    <div className="alert alert--ok">
      <strong>Connected</strong> in {result.latency_ms} ms · {result.broker_count} broker
      {result.broker_count === 1 ? "" : "s"} · {result.topic_count} topic{result.topic_count === 1 ? "" : "s"}
      {result.cluster_id && <span className="muted"> · cluster {result.cluster_id}</span>}
      {result.topics.length > 0 && (
        <div className="topic-chips">
          {result.topics.slice(0, 30).map((t) => (
            <code key={t}>{t}</code>
          ))}
          {result.topics.length > 30 && <span className="muted">+{result.topics.length - 30} more</span>}
        </div>
      )}
    </div>
  );
}

function Field({
  label,
  error,
  hint,
  children,
}: {
  label: string;
  error?: string;
  hint?: string;
  children: React.ReactNode;
}) {
  return (
    <label className={`field ${error ? "field--error" : ""}`}>
      <span className="field-label">{label}</span>
      {children}
      {error ? <span className="field-error">{error}</span> : hint && <span className="field-hint">{hint}</span>}
    </label>
  );
}

function ConnectionDrawer({ editing, onClose }: { editing: Connection | null; onClose: () => void }) {
  const qc = useQueryClient();
  const [f, setF] = useState<ConnectionForm>(editing ? formFromConnection(editing) : emptyForm);
  const [showErrors, setShowErrors] = useState(false);
  const [serverError, setServerError] = useState<ApiError | null>(null);
  const errs = validateForm(f);
  const set = <K extends keyof ConnectionForm>(k: K, v: ConnectionForm[K]) => setF((p) => ({ ...p, [k]: v }));

  const test = useMutation({ mutationFn: () => api.connections.testUnsaved(inputFromForm(f, editing?.id)) });
  const save = useMutation({
    mutationFn: () =>
      editing ? api.connections.update(editing.id, inputFromForm(f)) : api.connections.create(inputFromForm(f)),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["connections"] });
      onClose();
    },
    onError: (e) => setServerError(e instanceof ApiError ? e : new ApiError(0, "client", String(e))),
  });

  const submit = (e: React.FormEvent) => {
    e.preventDefault();
    setShowErrors(true);
    setServerError(null);
    if (Object.keys(errs).length === 0) save.mutate();
  };
  const err = (k: keyof ConnectionForm) => (showErrors ? errs[k] : undefined);
  const sasl = isSasl(f.security);

  return (
    <div className="drawer-backdrop" onMouseDown={(e) => e.target === e.currentTarget && onClose()}>
      <form className="drawer" onSubmit={submit}>
        <header className="drawer-head">
          <h2>{editing ? `Edit ${editing.name}` : "New connection"}</h2>
          <button type="button" className="btn btn--ghost" onClick={onClose} aria-label="Close">
            ✕
          </button>
        </header>
        <div className="drawer-body">
          <Field label="Name" error={err("name")}>
            <input value={f.name} onChange={(e) => set("name", e.target.value)} autoFocus placeholder="gateway-staging" />
          </Field>
          <Field label="Environment" hint="Shown as a badge everywhere. prod is record-only by default.">
            <div className="segmented">
              {environments.map((env) => (
                <button
                  type="button"
                  key={env}
                  className={f.environment === env ? `active seg--${env}` : ""}
                  onClick={() => set("environment", env)}
                >
                  {env}
                </button>
              ))}
            </div>
          </Field>
          <Field label="Bootstrap servers" error={err("bootstrap")} hint="host:port, separated by commas or new lines">
            <textarea
              rows={2}
              value={f.bootstrap}
              onChange={(e) => set("bootstrap", e.target.value)}
              placeholder="broker-1:9092, broker-2:9092"
            />
          </Field>

          <h3 className="section-title">Security</h3>
          <Field label="Protocol">
            <select value={f.security} onChange={(e) => set("security", e.target.value as Security)}>
              {securityOptions.map((o) => (
                <option key={o.value} value={o.value}>
                  {o.label}
                </option>
              ))}
            </select>
          </Field>
          {sasl && (
            <>
              <label className="check">
                <input type="checkbox" checked={f.tls} onChange={(e) => set("tls", e.target.checked)} /> Use TLS
                (SASL_SSL)
              </label>
              <div className="row2">
                <Field label="SASL username" error={err("saslUsername")}>
                  <input value={f.saslUsername} onChange={(e) => set("saslUsername", e.target.value)} autoComplete="off" />
                </Field>
                <Field label="SASL password" hint={f.hasStoredPassword && !f.saslPasswordTouched ? "Stored. Leave blank to keep." : undefined}>
                  <input
                    type="password"
                    autoComplete="new-password"
                    value={f.saslPassword}
                    placeholder={f.hasStoredPassword && !f.saslPasswordTouched ? "••••••••" : ""}
                    onChange={(e) => setF((p) => ({ ...p, saslPassword: e.target.value, saslPasswordTouched: true }))}
                  />
                </Field>
              </div>
            </>
          )}
          {(f.security === "SSL" || (sasl && f.tls)) && (
            <>
              <Field label="CA certificate (PEM, optional)" error={err("caCert")} hint="Added to the system trust store.">
                <textarea
                  rows={4}
                  className="mono"
                  value={f.caCert}
                  onChange={(e) => set("caCert", e.target.value)}
                  placeholder="-----BEGIN CERTIFICATE-----"
                />
              </Field>
              <label className="check">
                <input type="checkbox" checked={f.tlsSkipVerify} onChange={(e) => set("tlsSkipVerify", e.target.checked)} />{" "}
                Skip certificate verification (insecure)
              </label>
            </>
          )}

          <h3 className="section-title">Schema Registry (optional)</h3>
          <Field label="URL" error={err("schemaRegistryUrl")}>
            <input
              value={f.schemaRegistryUrl}
              onChange={(e) => set("schemaRegistryUrl", e.target.value)}
              placeholder="http://schema-registry:8081"
            />
          </Field>
          {f.schemaRegistryUrl.trim() && (
            <div className="row2">
              <Field label="Username">
                <input
                  value={f.srUsername}
                  autoComplete="off"
                  placeholder={f.hasStoredSR && !f.srTouched ? "(stored)" : ""}
                  onChange={(e) => setF((p) => ({ ...p, srUsername: e.target.value, srTouched: true }))}
                />
              </Field>
              <Field label="Password">
                <input
                  type="password"
                  autoComplete="new-password"
                  value={f.srPassword}
                  placeholder={f.hasStoredSR && !f.srTouched ? "••••••••" : ""}
                  onChange={(e) => setF((p) => ({ ...p, srPassword: e.target.value, srTouched: true }))}
                />
              </Field>
            </div>
          )}

          <TestResultView result={test.data} error={test.error} />
          {serverError && <div className="alert alert--error">{serverError.message}</div>}
        </div>
        <footer className="drawer-foot">
          <button
            type="button"
            className="btn"
            disabled={test.isPending || !!errs.bootstrap}
            onClick={() => test.mutate()}
          >
            {test.isPending ? "Testing…" : "Test connection"}
          </button>
          <div className="spacer" />
          <button type="button" className="btn btn--ghost" onClick={onClose}>
            Cancel
          </button>
          <button type="submit" className="btn btn--primary" disabled={save.isPending}>
            {save.isPending ? "Saving…" : "Save"}
          </button>
        </footer>
      </form>
    </div>
  );
}

function RowTest({ id }: { id: number }) {
  const t = useMutation({ mutationFn: () => api.connections.test(id) });
  return (
    <div className="row-test">
      <button className="btn btn--sm" onClick={() => t.mutate()} disabled={t.isPending}>
        {t.isPending ? "Testing…" : "Test"}
      </button>
      {t.data && (
        <span className="ok" title={t.data.topics.join(", ")}>
          ✓ {t.data.broker_count} broker{t.data.broker_count === 1 ? "" : "s"} · {t.data.topic_count} topic
          {t.data.topic_count === 1 ? "" : "s"}
        </span>
      )}
      {t.error && (
        <span className="bad" title={t.error.message}>
          ✗ {t.error.message.length > 60 ? t.error.message.slice(0, 60) + "…" : t.error.message}
        </span>
      )}
    </div>
  );
}

export function ConnectionsPage() {
  const qc = useQueryClient();
  const { data, isLoading, error } = useQuery({ queryKey: ["connections"], queryFn: api.connections.list });
  const [editing, setEditing] = useState<Connection | null | "new">(null);
  const del = useMutation({
    mutationFn: (id: number) => api.connections.remove(id),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["connections"] }),
  });

  return (
    <div className="page">
      <div className="page-head">
        <div>
          <h1>Connections</h1>
          <p className="muted">Kafka clusters to record from and play into.</p>
        </div>
        <button className="btn btn--primary" onClick={() => setEditing("new")}>
          + New connection
        </button>
      </div>

      {error && <div className="alert alert--error">{error.message}</div>}
      {del.error && <div className="alert alert--error">{del.error.message}</div>}
      {isLoading ? (
        <div className="empty">Loading…</div>
      ) : data && data.length === 0 ? (
        <div className="empty">
          <p>No connections yet.</p>
          <button className="btn btn--primary" onClick={() => setEditing("new")}>
            Add your first cluster
          </button>
        </div>
      ) : (
        <div className="table-wrap">
        <table className="table">
          <thead>
            <tr>
              <th>Name</th>
              <th>Environment</th>
              <th>Bootstrap servers</th>
              <th>Security</th>
              <th>Schema Registry</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {data?.map((c) => (
              <tr key={c.id}>
                <td className="strong">{c.name}</td>
                <td>
                  <EnvBadge env={c.environment} />
                </td>
                <td className="mono small">{c.bootstrap_servers.join(", ")}</td>
                <td className="small">
                  {securityLabel(c.security)}
                  {c.tls && c.security !== "SSL" ? " + TLS" : ""}
                </td>
                <td className="small muted">{c.schema_registry_url || "—"}</td>
                <td className="actions">
                  <RowTest id={c.id} />
                  <button className="btn btn--sm btn--ghost" onClick={() => setEditing(c)}>
                    Edit
                  </button>
                  <button
                    className="btn btn--sm btn--ghost btn--danger"
                    onClick={() => {
                      if (confirm(`Delete connection "${c.name}"? Tapes recorded from it are kept.`)) del.mutate(c.id);
                    }}
                  >
                    Delete
                  </button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
        </div>
      )}

      {editing !== null && (
        <ConnectionDrawer
          key={editing === "new" ? "new" : editing.id}
          editing={editing === "new" ? null : editing}
          onClose={() => setEditing(null)}
        />
      )}
    </div>
  );
}
