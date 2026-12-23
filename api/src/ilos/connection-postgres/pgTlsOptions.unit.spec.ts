import assert from "node:assert/strict";
import { afterEach, describe, it } from "node:test";
import { assertThrows } from "@/lib/test/assert.ts";
import { setEnv } from "@/lib/env/index.ts";
import { pgTlsOptions } from "./pgTlsOptions.ts";

const CA = "-----BEGIN CERTIFICATE-----\nabc\n-----END CERTIFICATE-----";
const DSN = "postgres://user:p%40ss@172.16.0.6:5432/rpc";
const KEYS = ["APP_POSTGRES_CA", "APP_POSTGRES_INSECURE", "NODE_ENV", "APP_ENV", "APP_POSTGRES_CA_PATH"];

describe("pgTlsOptions", () => {
  afterEach(() => KEYS.forEach((k) => setEnv(k)));

  it("verifies the server with the CA", () => {
    setEnv("APP_POSTGRES_CA", CA);
    assert.deepStrictEqual(pgTlsOptions(DSN), {
      hostname: "172.16.0.6",
      port: 5432,
      user: "user",
      password: "p@ss",
      database: "rpc",
      tls: { enabled: true, enforce: true, caCertificates: [CA] },
    });
  });

  it("ignores sslmode in the DSN", () => {
    setEnv("APP_POSTGRES_CA", CA);
    assert.deepStrictEqual(pgTlsOptions(`${DSN}?sslmode=verify-full`), pgTlsOptions(DSN));
    assert.deepStrictEqual(pgTlsOptions(`${DSN}?sslmode=require`).tls?.enforce, true);
  });

  it("restores escaped newlines in the CA", () => {
    setEnv("APP_POSTGRES_CA", CA.replaceAll("\n", "\\n"));
    assert.deepStrictEqual(pgTlsOptions(DSN).tls?.caCertificates, [CA]);
  });

  it("fails closed without CA, insecure flag nor sslmode, whatever the environment", () => {
    assertThrows(() => pgTlsOptions(DSN), Error, "APP_POSTGRES_CA or APP_POSTGRES_INSECURE");
    assertThrows(() => pgTlsOptions(`${DSN}?sslmode=disable`), Error, "APP_POSTGRES_CA or APP_POSTGRES_INSECURE");
  });

  it("sslmode without CA verifies against system roots (DENO_CERT), even in production", () => {
    const expected = { enabled: true, enforce: true, caCertificates: [] };
    assert.deepStrictEqual(pgTlsOptions(`${DSN}?sslmode=require`).tls, expected);
    setEnv("APP_ENV", "production");
    assert.deepStrictEqual(pgTlsOptions(`${DSN}?sslmode=require`).tls, expected);
  });

  it("does not enforce TLS when insecure", () => {
    setEnv("APP_POSTGRES_INSECURE", "true");
    assert.deepStrictEqual(pgTlsOptions(DSN).tls, { enabled: true, enforce: false, caCertificates: [] });
  });

  it("insecure takes precedence over the CA (dev only)", () => {
    setEnv("APP_POSTGRES_CA", CA);
    setEnv("APP_POSTGRES_INSECURE", "true");
    assert.deepStrictEqual(pgTlsOptions(DSN).tls, { enabled: true, enforce: false, caCertificates: [] });
  });

  it("refuses insecure in production or demo", () => {
    setEnv("APP_POSTGRES_INSECURE", "true");
    for (const key of ["NODE_ENV", "APP_ENV"]) {
      for (const env of ["production", "demo"]) {
        setEnv(key, env);
        assertThrows(() => pgTlsOptions(DSN), Error, "forbidden in production");
        setEnv(key);
      }
    }
  });

  it("reads the CA from APP_POSTGRES_CA_PATH", () => {
    const path = Deno.makeTempFileSync();
    Deno.writeTextFileSync(path, CA);
    setEnv("APP_POSTGRES_CA_PATH", path);
    assert.deepStrictEqual(pgTlsOptions(DSN).tls?.caCertificates, [CA]);
    Deno.removeSync(path);
  });

  it("fails when APP_POSTGRES_CA_PATH points to an empty file", () => {
    const path = Deno.makeTempFileSync();
    setEnv("APP_POSTGRES_CA_PATH", path);
    assertThrows(() => pgTlsOptions(DSN), Error, "empty file");
    Deno.removeSync(path);
  });
});
