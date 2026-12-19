// Thin typed client for the Kassette REST API.

export type Environment = "local" | "test" | "staging" | "prod";
export type Security = "PLAINTEXT" | "SSL" | "SASL_PLAIN" | "SASL_SCRAM_256" | "SASL_SCRAM_512";

export interface Connection {
  id: number;
  name: string;
  environment: Environment;
  bootstrap_servers: string[];
  security: Security;
  tls: boolean;
  tls_skip_verify: boolean;
  ca_cert: string;
  sasl_username: string;
  schema_registry_url: string;
  has_sasl_password: boolean;
  has_schema_registry_credentials: boolean;
  created_at: string;
  updated_at: string;
}

/** Body for create/update/test. Secret fields: undefined = keep, "" = clear. */
export interface ConnectionInput {
  id?: number;
  name: string;
  environment: Environment;
  bootstrap_servers: string[];
  security: Security;
  tls: boolean;
  tls_skip_verify: boolean;
  ca_cert: string;
  sasl_username: string;
  sasl_password?: string;
  schema_registry_url: string;
  schema_registry_username?: string;
  schema_registry_password?: string;
}

export interface TestResult {
  cluster_id: string;
  controller_id: number;
  broker_count: number;
  topic_count: number;
  topics: string[];
  brokers: { node_id: number; host: string; port: number; rack?: string }[];
  latency_ms: number;
}

export interface TopicInfo {
  name: string;
  partitions: number;
  replicas: number;
  internal: boolean;
}

export interface StorageStats {
  db_bytes: number;
  wal_bytes: number;
  disk_free_bytes: number;
  disk_total_bytes: number;
}

export interface TapeTopic {
  topic: string;
  partitions: number;
  record_count: number;
  size_bytes: number;
}

export type TapeStatus = "recording" | "complete" | "incomplete" | "importing";

export interface Tape {
  id: number;
  name: string;
  description: string;
  status: TapeStatus;
  kind: string;
  source_connection_id?: number;
  source_connection_name: string;
  parent_tape_id?: number;
  ts_min_ms: number;
  ts_max_ms: number;
  record_count: number;
  size_bytes: number;
  tags: string[];
  topics: TapeTopic[];
  created_at: string;
}

export type JobType = "record" | "play" | "perf" | "export" | "import";
export type JobStatus = "pending" | "running" | "stopping" | "succeeded" | "failed" | "cancelled" | "interrupted";
export const terminalStatuses: JobStatus[] = ["succeeded", "failed", "cancelled", "interrupted"];

export interface Job<P = any, S = any> {
  id: number;
  type: JobType;
  status: JobStatus;
  params: P;
  connection_id?: number;
  tape_id?: number;
  mixtape_id?: number;
  created_by: string;
  error?: string;
  summary?: S;
  created_at: string;
  started_at?: string;
  finished_at?: string;
}

export type StartMode = "latest" | "earliest" | "timestamp";

export interface RecordParams {
  connection_id: number;
  name: string;
  description?: string;
  tags?: string[];
  topics?: string[];
  topic_regex?: string;
  start: StartMode;
  from_ms?: number;
  stop: { at_end?: boolean; to_ms?: number; max_messages?: number; duration_ms?: number };
}

export interface TopicCount {
  records: number;
  bytes: number;
}

export interface RecordSample {
  elapsed_ms: number;
  records: number;
  bytes: number;
  rate: number;
  byte_rate: number;
  topics: Record<string, TopicCount>;
  partitions_done: number;
  partitions_total: number;
  bounded: boolean;
}

export interface RecordSummary {
  tape_id: number;
  tape_name: string;
  records: number;
  bytes: number;
  topics: Record<string, TopicCount>;
  partitions: number;
  stopped_by: string;
  ts_min_ms?: number;
  ts_max_ms?: number;
  duration_ms: number;
}

export interface MetricSample<S = any> {
  t: number;
  sample: S;
}

export class ApiError extends Error {
  constructor(
    public status: number,
    public code: string,
    message: string,
    public field?: string,
  ) {
    super(message);
  }
}

async function request<T>(method: string, path: string, body?: unknown): Promise<T> {
  const res = await fetch(`/api/v1${path}`, {
    method,
    headers: body !== undefined ? { "Content-Type": "application/json" } : undefined,
    body: body !== undefined ? JSON.stringify(body) : undefined,
    credentials: "same-origin",
  });
  if (res.status === 204) return undefined as T;
  const text = await res.text();
  let data: any = undefined;
  try {
    data = text ? JSON.parse(text) : undefined;
  } catch {
    /* non-JSON error body */
  }
  if (!res.ok) {
    const e = data?.error;
    throw new ApiError(res.status, e?.code ?? "http", e?.message ?? (text || res.statusText), e?.details?.field);
  }
  return data as T;
}

export const api = {
  connections: {
    list: () => request<{ items: Connection[] }>("GET", "/connections").then((r) => r.items),
    get: (id: number) => request<Connection>("GET", `/connections/${id}`),
    create: (c: ConnectionInput) => request<Connection>("POST", "/connections", c),
    update: (id: number, c: ConnectionInput) => request<Connection>("PUT", `/connections/${id}`, c),
    remove: (id: number) => request<void>("DELETE", `/connections/${id}`),
    test: (id: number) => request<TestResult>("POST", `/connections/${id}/test`),
    testUnsaved: (c: ConnectionInput) => request<TestResult>("POST", "/connections/test", c),
    topics: (id: number, q = "", regex = false) =>
      request<{ items: TopicInfo[] }>(
        "GET",
        `/connections/${id}/topics?${new URLSearchParams(regex ? { regex: q } : { q })}`,
      ).then((r) => r.items),
  },
  tapes: {
    list: (q = "", tag = "") =>
      request<{ items: Tape[] }>("GET", `/tapes?${new URLSearchParams({ q, tag })}`).then((r) => r.items),
    get: (id: number) => request<Tape>("GET", `/tapes/${id}`),
  },
  jobs: {
    list: (params: { type?: JobType; status?: JobStatus; limit?: number } = {}) =>
      request<{ items: Job[] }>(
        "GET",
        `/jobs?${new URLSearchParams(Object.entries(params).map(([k, v]) => [k, String(v)]))}`,
      ).then((r) => r.items),
    get: (id: number) => request<Job>("GET", `/jobs/${id}`),
    metrics: <S,>(id: number, since = 0) =>
      request<{ items: MetricSample<S>[] }>("GET", `/jobs/${id}/metrics?since=${since}`).then((r) => r.items),
    record: (p: RecordParams) => request<Job<RecordParams>>("POST", "/jobs/record", p),
    stop: (id: number) => request<void>("POST", `/jobs/${id}/stop`),
    cancel: (id: number) => request<void>("POST", `/jobs/${id}/cancel`),
    stopAll: () => request<{ cancelled: number }>("POST", "/jobs/stop-all"),
    eventsUrl: (id: number) => `/api/v1/jobs/${id}/events`,
    reportUrl: (id: number) => `/api/v1/jobs/${id}/report.json`,
  },
  system: {
    storage: () => request<StorageStats>("GET", "/system/storage"),
    info: () => request<{ version: string }>("GET", "/system/info"),
  },
};

export const globalEventsUrl = "/api/v1/events";

export function formatNumber(n: number): string {
  return Math.round(n).toLocaleString("en-US");
}

export function formatDuration(ms: number): string {
  if (!Number.isFinite(ms) || ms < 0) return "—";
  const s = Math.floor(ms / 1000);
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const sec = s % 60;
  if (h > 0) return `${h}h ${String(m).padStart(2, "0")}m`;
  if (m > 0) return `${m}m ${String(sec).padStart(2, "0")}s`;
  return `${sec}s`;
}

export function formatTime(ms: number | string | undefined): string {
  if (ms === undefined || ms === 0 || ms === "") return "—";
  const d = typeof ms === "number" ? new Date(ms) : new Date(ms);
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

export function formatBytes(n: number): string {
  if (!Number.isFinite(n) || n <= 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  const i = Math.min(units.length - 1, Math.floor(Math.log(n) / Math.log(1024)));
  const v = n / 1024 ** i;
  return `${v >= 100 || i === 0 ? v.toFixed(0) : v.toFixed(1)} ${units[i]}`;
}
