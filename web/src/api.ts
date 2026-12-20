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

export type KeyMode = "exact" | "prefix" | "contains";

export interface MessageFilter {
  topics?: string[];
  partition?: number;
  key?: string;
  key_mode?: KeyMode;
  from_ms?: number;
  to_ms?: number;
  text?: string;
  jsonpath?: string;
  jsonpath_eq?: string;
  seqs?: [number, number][];
}

export interface MessagePreview {
  tape_id: number;
  seq: number;
  topic: string;
  partition: number;
  offset: number;
  timestamp_ms: number;
  key_preview: string;
  key_null: boolean;
  key_binary: boolean;
  key_size: number;
  value_preview: string;
  value_null: boolean;
  value_binary: boolean;
  value_json: boolean;
  value_size: number;
  header_count: number;
}

export interface Header {
  key: string;
  value: string | null; // base64
}

export interface Message extends MessagePreview {
  key: string | null; // base64
  value: string | null; // base64
  headers: Header[];
}

export interface Page<T> {
  items: T[];
  next_cursor?: string;
}

export interface MixtapePart {
  tape_id: number;
  filter: MessageFilter;
}

export interface Mixtape {
  id: number;
  name: string;
  description: string;
  parts: MixtapePart[];
  record_count: number;
  created_at: string;
  updated_at: string;
}

export interface MixtapeInput {
  name: string;
  description: string;
  parts: MixtapePart[];
}

// filterParams renders a filter as URL parameters for the messages endpoints.
export function filterParams(f: MessageFilter): URLSearchParams {
  const p = new URLSearchParams();
  for (const t of f.topics ?? []) p.append("topic", t);
  if (f.partition !== undefined) p.set("partition", String(f.partition));
  if (f.key) {
    p.set("key", f.key);
    if (f.key_mode && f.key_mode !== "exact") p.set("key_mode", f.key_mode);
  }
  if (f.from_ms) p.set("from_ms", String(f.from_ms));
  if (f.to_ms) p.set("to_ms", String(f.to_ms));
  if (f.text) p.set("text", f.text);
  if (f.jsonpath) {
    p.set("jsonpath", f.jsonpath);
    if (f.jsonpath_eq !== undefined) p.set("jsonpath_eq", f.jsonpath_eq);
  }
  return p;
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

export type Partitioning = "keep" | "key";
export type TimestampMode = "original" | "shift" | "send_time";
export const compressions = ["none", "gzip", "snappy", "lz4", "zstd"] as const;
export type Compression = (typeof compressions)[number];

export interface SourceRef {
  tape_id?: number;
  mixtape_id?: number;
}

export interface PlayParams {
  source: SourceRef;
  connection_id: number;
  topic_map?: Record<string, string>;
  speed?: number;
  max_speed?: boolean;
  loops?: number;
  loop_forever?: boolean;
  loop_gap_ms?: number;
  partitioning?: Partitioning;
  timestamps?: TimestampMode;
  compression?: Compression;
}

export interface SourceTopic {
  topic: string;
  partitions: number; // highest source partition used + 1
  count: number;
}

export interface PlaySource {
  ref: SourceRef;
  kind: "tape" | "mixtape";
  name: string;
  count: number;
  ts_min_ms: number;
  ts_max_ms: number;
  topics: SourceTopic[];
}

export interface TopicCheck {
  source: string;
  target: string;
  messages: number;
  source_partitions: number;
  target_partitions: number; // -1 = missing
  problem?: string;
}

export interface Preflight {
  topics: TopicCheck[];
  ok: boolean;
  warnings?: string[];
}

export interface DryRunMessage {
  loop: number;
  tape_id: number;
  seq: number;
  source_topic: string;
  source_partition: number;
  topic: string;
  partition: number | null;
  timestamp_ms: number;
  send_offset_ms: number;
  key: string | null; // base64
  value: string | null; // base64
  headers: Header[] | null;
}

export interface DryRun {
  source: PlaySource;
  preflight: Preflight;
  messages: DryRunMessage[];
  loop_duration_ms: number;
}

export interface Latency {
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
}

export interface PlaySample {
  elapsed_ms: number;
  sent: number;
  acked: number;
  errors: number;
  bytes: number;
  rate: number;
  byte_rate: number;
  latency: Latency;
  loop: number;
  loops: number; // 0 = until stopped
  loop_sent: number;
  loop_total: number;
  behind_ms: number;
  wait_ms: number;
  topics: Record<string, number>;
}

export interface PlaySummary {
  source: PlaySource;
  target: string;
  sent: number;
  acked: number;
  errors: number;
  bytes: number;
  loops_completed: number;
  stopped_by: string;
  duration_ms: number;
  latency: Latency;
  max_behind_ms: number;
  topics: Record<string, number>;
  first_error?: string;
}

export interface MetricSample<S = any> {
  t: number;
  sample: S;
}

export interface TransferSample {
  elapsed_ms: number;
  rows: number;
  total: number;
  bytes: number;
  rate: number;
}

export interface ExportSummary {
  kind: "tape" | "mixtape";
  name: string;
  rows: number;
  file_bytes: number;
  duration_ms: number;
}

export interface ImportParams {
  name?: string;
  description?: string;
  tags?: string[];
  file_name?: string;
}

export interface ImportSummary {
  tape_id: number;
  tape_name: string;
  rows: number;
  bytes: number;
  topics: Record<string, number>;
  stopped_by: "end" | "user" | "cancelled" | "error";
  duration_ms: number;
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

/** Uploads a Parquet file; onProgress gets 0..1 while the bytes go up. */
function uploadImport(file: File, meta: { name: string; description: string; tags: string }, onProgress?: (f: number) => void) {
  return new Promise<Job<ImportParams, ImportSummary>>((resolve, reject) => {
    const fd = new FormData();
    if (meta.name.trim()) fd.append("name", meta.name.trim());
    if (meta.description.trim()) fd.append("description", meta.description.trim());
    if (meta.tags.trim()) fd.append("tags", meta.tags);
    fd.append("file", file);
    const xhr = new XMLHttpRequest();
    xhr.open("POST", "/api/v1/tapes/import");
    xhr.upload.onprogress = (e) => e.lengthComputable && onProgress?.(e.loaded / e.total);
    xhr.onerror = () => reject(new ApiError(0, "network", "upload failed: the connection was lost"));
    xhr.onload = () => {
      let data: any;
      try {
        data = JSON.parse(xhr.responseText);
      } catch {
        /* non-JSON */
      }
      if (xhr.status >= 200 && xhr.status < 300) resolve(data);
      else {
        const e = data?.error;
        reject(new ApiError(xhr.status, e?.code ?? "http", e?.message ?? (xhr.responseText || xhr.statusText), e?.details?.field));
      }
    };
    xhr.send(fd);
  });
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
    update: (id: number, u: { name?: string; description?: string; tags?: string[] }) =>
      request<Tape>("PATCH", `/tapes/${id}`, u),
    remove: (id: number, force = false) => request<void>("DELETE", `/tapes/${id}${force ? "?force=true" : ""}`),
    duplicate: (id: number, name = "") => request<Tape>("POST", `/tapes/${id}/duplicate`, { name }),
    exportUrl: (id: number) => `/api/v1/tapes/${id}/export.parquet`,
    import: uploadImport,
    messages: (id: number, f: MessageFilter, cursor?: string, limit = 200) => {
      const p = filterParams(f);
      if (cursor) p.set("cursor", cursor);
      p.set("limit", String(limit));
      return request<Page<MessagePreview>>("GET", `/tapes/${id}/messages?${p}`);
    },
    count: (id: number, f: MessageFilter) =>
      request<{ count: number }>("GET", `/tapes/${id}/messages/count?${filterParams(f)}`).then((r) => r.count),
    message: (id: number, seq: number) => request<Message>("GET", `/tapes/${id}/messages/${seq}`),
    saveEdit: (id: number, seq: number, m: { key: string | null; value: string | null; headers: Header[] }) =>
      request<{ tape: Tape; message: Message }>("POST", `/tapes/${id}/messages/${seq}/edits`, m),
  },
  mixtapes: {
    list: () => request<{ items: Mixtape[] }>("GET", "/mixtapes").then((r) => r.items),
    get: (id: number) => request<Mixtape>("GET", `/mixtapes/${id}`),
    create: (m: MixtapeInput) => request<Mixtape>("POST", "/mixtapes", m),
    update: (id: number, m: MixtapeInput) => request<Mixtape>("PUT", `/mixtapes/${id}`, m),
    remove: (id: number) => request<void>("DELETE", `/mixtapes/${id}`),
    exportUrl: (id: number) => `/api/v1/mixtapes/${id}/export.parquet`,
    addParts: (id: number, parts: MixtapePart[]) => request<Mixtape>("POST", `/mixtapes/${id}/parts`, { parts }),
    count: (parts: MixtapePart[]) =>
      request<{ count: number }>("POST", "/mixtapes/count", { parts }).then((r) => r.count),
    messages: (id: number, cursor?: string, limit = 200) =>
      request<Page<MessagePreview>>(
        "GET",
        `/mixtapes/${id}/messages?${new URLSearchParams(cursor ? { cursor, limit: String(limit) } : { limit: String(limit) })}`,
      ),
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
    play: (p: PlayParams) => request<Job<PlayParams>>("POST", "/jobs/play", p),
    dryRun: (p: PlayParams, n = 20) => request<DryRun>("POST", "/jobs/play/dry-run", { ...p, n }),
    playSource: (ref: SourceRef) =>
      request<PlaySource>(
        "GET",
        `/jobs/play/source?${new URLSearchParams(ref.tape_id ? { tape_id: String(ref.tape_id) } : { mixtape_id: String(ref.mixtape_id) })}`,
      ),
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

// formatRange shows a time range compactly: the date once when both ends
// fall on the same day.
// Returns [date line, time line].
export function formatRange(from: number, to: number): [string, string] {
  const a = new Date(from);
  const b = new Date(to);
  const time = (d: Date) => d.toLocaleTimeString(undefined, { hour12: false });
  const date = (d: Date) =>
    d.toLocaleDateString(undefined, { month: "short", day: "numeric", year: d.getFullYear() === new Date().getFullYear() ? undefined : "numeric" });
  if (a.toDateString() === b.toDateString()) return [date(a), `${time(a)} → ${time(b)}`];
  return [`${date(a)} → ${date(b)}`, `${time(a)} → ${time(b)}`];
}
