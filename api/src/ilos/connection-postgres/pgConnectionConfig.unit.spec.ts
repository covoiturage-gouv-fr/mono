import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import assert from "node:assert/strict";
import { afterEach, describe, it } from "node:test";
import { assertObjectMatch, assertThrows } from "#/lib/test/assert.ts";
import { setEnv } from "#/lib/env/index.ts";
import { pgConnectionConfig } from "./pgConnectionConfig.ts";

const CA = "-----BEGIN CERTIFICATE-----\nabc\n-----END CERTIFICATE-----";
const DSN = "postgres://user:p%40ss@172.16.0.6:5432/rpc";
const KEYS = ["APP_POSTGRES_CA", "APP_POSTGRES_INSECURE", "NODE_ENV", "APP_ENV", "APP_POSTGRES_CA_PATH"];

describe("pgConnectionConfig", () => {
  afterEach(() => KEYS.forEach((k) => setEnv(k)));

  it("verifies the server with the CA", () => {
    setEnv("APP_POSTGRES_CA", CA);
    assert.deepStrictEqual(pgConnectionConfig(DSN), {
      host: "172.16.0.6",
      port: 5432,
      user: "user",
      password: "p@ss",
      database: "rpc",
      ssl: { ca: CA, rejectUnauthorized: true },
    });
  });

  it("never hands the DSN to pg, so sslmode cannot override ssl", () => {
    setEnv("APP_POSTGRES_CA", CA);
    assert.ok(!("connectionString" in pgConnectionConfig(`${DSN}?sslmode=verify-full`)));
  });

  it("ignores sslmode in the DSN when a CA is set", () => {
    setEnv("APP_POSTGRES_CA", CA);
    assert.deepStrictEqual(pgConnectionConfig(`${DSN}?sslmode=verify-full`), pgConnectionConfig(DSN));
    assert.deepStrictEqual(pgConnectionConfig(`${DSN}?sslmode=require`).ssl, { ca: CA, rejectUnauthorized: true });
  });

  it("keeps IPv6 hosts without brackets", () => {
    setEnv("APP_POSTGRES_CA", CA);
    assertObjectMatch(pgConnectionConfig("postgres://u:p@[::1]:6432/rpc"), { host: "::1", port: 6432 });
  });

  it("restores escaped newlines in the CA", () => {
    setEnv("APP_POSTGRES_CA", CA.replaceAll("\n", "\\n"));
    assert.deepStrictEqual(pgConnectionConfig(DSN).ssl, { ca: CA, rejectUnauthorized: true });
  });

  it("fails closed without CA, insecure flag nor sslmode, whatever the environment", () => {
    assertThrows(() => pgConnectionConfig(DSN), Error, "APP_POSTGRES_CA or APP_POSTGRES_INSECURE");
    assertThrows(() => pgConnectionConfig(`${DSN}?sslmode=disable`), Error, "APP_POSTGRES_CA or APP_POSTGRES_INSECURE");
  });

  it("sslmode without CA uses system roots, still verified, even in production", () => {
    assert.deepStrictEqual(pgConnectionConfig(`${DSN}?sslmode=require`).ssl, true);
    setEnv("APP_ENV", "production");
    assert.deepStrictEqual(pgConnectionConfig(`${DSN}?sslmode=require`).ssl, true);
  });

  it("only skips verification when insecure", () => {
    setEnv("APP_POSTGRES_INSECURE", "true");
    assert.deepStrictEqual(pgConnectionConfig(`${DSN}?sslmode=require`).ssl, { rejectUnauthorized: false });
  });

  it("insecure without sslmode stays plain (local compose, CI)", () => {
    setEnv("APP_POSTGRES_INSECURE", "true");
    assert.deepStrictEqual(pgConnectionConfig(DSN).ssl, false);
  });

  it("insecure takes precedence over the CA (dev only)", () => {
    setEnv("APP_POSTGRES_CA", CA);
    setEnv("APP_POSTGRES_INSECURE", "true");
    assert.deepStrictEqual(pgConnectionConfig(DSN).ssl, false);
  });

  it("refuses insecure in production, demo or shadow", () => {
    setEnv("APP_POSTGRES_INSECURE", "true");
    for (const key of ["NODE_ENV", "APP_ENV"]) {
      for (const env of ["production", "demo", "shadow"]) {
        setEnv(key, env);
        assertThrows(() => pgConnectionConfig(DSN), Error, "forbidden in production");
        setEnv(key);
      }
    }
  });

  it("reads the CA from APP_POSTGRES_CA_PATH", () => {
    const dir = mkdtempSync(join(tmpdir(), "pgca-"));
    const path = join(dir, "ca.pem");
    writeFileSync(path, `${CA}\n`);
    setEnv("APP_POSTGRES_CA_PATH", path);
    try {
      assert.deepStrictEqual(pgConnectionConfig(DSN).ssl, { ca: CA, rejectUnauthorized: true });
    } finally {
      rmSync(dir, { recursive: true });
    }
  });

  it("fails when APP_POSTGRES_CA_PATH points to an empty file", () => {
    const dir = mkdtempSync(join(tmpdir(), "pgca-"));
    const path = join(dir, "ca.pem");
    writeFileSync(path, "");
    setEnv("APP_POSTGRES_CA_PATH", path);
    try {
      assertThrows(() => pgConnectionConfig(DSN), Error, "empty file");
    } finally {
      rmSync(dir, { recursive: true });
    }
  });
});
