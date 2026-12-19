// Pure form logic for the connection editor (unit-tested, no React).
import type { Connection, ConnectionInput, Environment, Security } from "../api";

export interface ConnectionForm {
  name: string;
  environment: Environment;
  bootstrap: string; // comma or newline separated
  security: Security;
  tls: boolean;
  tlsSkipVerify: boolean;
  caCert: string;
  saslUsername: string;
  saslPassword: string;
  /** true once the user typed in the password field (or there was none stored). */
  saslPasswordTouched: boolean;
  hasStoredPassword: boolean;
  schemaRegistryUrl: string;
  srUsername: string;
  srPassword: string;
  srTouched: boolean;
  hasStoredSR: boolean;
}

export const emptyForm: ConnectionForm = {
  name: "",
  environment: "local",
  bootstrap: "",
  security: "PLAINTEXT",
  tls: false,
  tlsSkipVerify: false,
  caCert: "",
  saslUsername: "",
  saslPassword: "",
  saslPasswordTouched: false,
  hasStoredPassword: false,
  schemaRegistryUrl: "",
  srUsername: "",
  srPassword: "",
  srTouched: false,
  hasStoredSR: false,
};

export const isSasl = (s: Security) => s.startsWith("SASL_");

export function formFromConnection(c: Connection): ConnectionForm {
  return {
    ...emptyForm,
    name: c.name,
    environment: c.environment,
    bootstrap: c.bootstrap_servers.join(", "),
    security: c.security,
    tls: c.tls,
    tlsSkipVerify: c.tls_skip_verify,
    caCert: c.ca_cert,
    saslUsername: c.sasl_username,
    hasStoredPassword: c.has_sasl_password,
    schemaRegistryUrl: c.schema_registry_url,
    hasStoredSR: c.has_schema_registry_credentials,
  };
}

export function parseBootstrap(s: string): string[] {
  return s
    .split(/[\s,]+/)
    .map((x) => x.trim())
    .filter(Boolean);
}

/**
 * Converts the form to an API body. Untouched secret fields are omitted so the
 * server keeps the stored values; a touched-but-empty field clears them.
 */
export function inputFromForm(f: ConnectionForm, id?: number): ConnectionInput {
  const sasl = isSasl(f.security);
  const body: ConnectionInput = {
    name: f.name.trim(),
    environment: f.environment,
    bootstrap_servers: parseBootstrap(f.bootstrap),
    security: f.security,
    tls: f.security === "SSL" ? true : f.security === "PLAINTEXT" ? false : f.tls,
    tls_skip_verify: f.tlsSkipVerify,
    ca_cert: f.caCert.trim(),
    sasl_username: sasl ? f.saslUsername.trim() : "",
    schema_registry_url: f.schemaRegistryUrl.trim(),
  };
  if (id !== undefined) body.id = id;
  if (sasl && (f.saslPasswordTouched || !f.hasStoredPassword)) body.sasl_password = f.saslPassword;
  if (f.srTouched || !f.hasStoredSR) {
    body.schema_registry_username = f.srUsername;
    body.schema_registry_password = f.srPassword;
  }
  return body;
}

/** Client-side checks mirroring the server, for instant feedback. */
export function validateForm(f: ConnectionForm): Partial<Record<keyof ConnectionForm, string>> {
  const errs: Partial<Record<keyof ConnectionForm, string>> = {};
  if (!f.name.trim()) errs.name = "Name is required";
  const bs = parseBootstrap(f.bootstrap);
  if (bs.length === 0) errs.bootstrap = "At least one host:port";
  else {
    const bad = bs.find((b) => !/^.+:\d+$/.test(b));
    if (bad) errs.bootstrap = `"${bad}" must be host:port`;
  }
  if (isSasl(f.security) && !f.saslUsername.trim()) errs.saslUsername = "Username is required for SASL";
  if (f.caCert.trim() && !f.caCert.includes("-----BEGIN CERTIFICATE-----")) errs.caCert = "Must be a PEM certificate";
  if (f.schemaRegistryUrl.trim() && !/^https?:\/\//.test(f.schemaRegistryUrl.trim()))
    errs.schemaRegistryUrl = "Must start with http:// or https://";
  return errs;
}
