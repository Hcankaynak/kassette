import { describe, expect, it } from "vitest";
import { emptyForm, formFromConnection, inputFromForm, parseBootstrap, validateForm } from "./form";
import type { Connection } from "../api";

const stored: Connection = {
  id: 7,
  name: "staging",
  environment: "staging",
  bootstrap_servers: ["a:9092", "b:9092"],
  security: "SASL_SCRAM_512",
  tls: true,
  tls_skip_verify: false,
  ca_cert: "",
  sasl_username: "svc",
  schema_registry_url: "",
  has_sasl_password: true,
  has_schema_registry_credentials: false,
  created_at: "",
  updated_at: "",
};

describe("connection form", () => {
  it("parses bootstrap lists with commas, spaces and newlines", () => {
    expect(parseBootstrap(" a:1, b:2\nc:3 ")).toEqual(["a:1", "b:2", "c:3"]);
  });

  it("omits an untouched stored password so the server keeps it", () => {
    const body = inputFromForm(formFromConnection(stored), 7);
    expect(body).not.toHaveProperty("sasl_password");
    expect(body.id).toBe(7);
    expect(body.tls).toBe(true);
  });

  it("sends an empty password when the user cleared it", () => {
    const f = { ...formFromConnection(stored), saslPassword: "", saslPasswordTouched: true };
    expect(inputFromForm(f).sasl_password).toBe("");
  });

  it("drops SASL fields for PLAINTEXT and forces TLS for SSL", () => {
    const f = { ...emptyForm, security: "PLAINTEXT" as const, saslUsername: "x", saslPassword: "y", tls: true };
    const b = inputFromForm(f);
    expect(b.sasl_username).toBe("");
    expect(b).not.toHaveProperty("sasl_password");
    expect(b.tls).toBe(false);
    expect(inputFromForm({ ...emptyForm, security: "SSL" }).tls).toBe(true);
  });

  it("validates required fields", () => {
    const errs = validateForm({ ...emptyForm, bootstrap: "nohost", security: "SASL_PLAIN" });
    expect(Object.keys(errs).sort()).toEqual(["bootstrap", "name", "saslUsername"]);
    expect(validateForm({ ...emptyForm, name: "x", bootstrap: "h:1" })).toEqual({});
  });
});
