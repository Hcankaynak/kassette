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
  system: {
    storage: () => request<StorageStats>("GET", "/system/storage"),
    info: () => request<{ version: string }>("GET", "/system/info"),
  },
};

export function formatBytes(n: number): string {
  if (!Number.isFinite(n) || n <= 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  const i = Math.min(units.length - 1, Math.floor(Math.log(n) / Math.log(1024)));
  const v = n / 1024 ** i;
  return `${v >= 100 || i === 0 ? v.toFixed(0) : v.toFixed(1)} ${units[i]}`;
}
