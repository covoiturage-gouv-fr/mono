import assert from "node:assert/strict";
import { afterEach, describe, it } from "node:test";
import { assertObjectMatch, assertThrows } from "@/lib/test/assert.ts";
import { setEnv } from "@/lib/env/index.ts";
import { legacyPgConnectionConfig } from "./LegacyPostgresConnection.ts";

const CA = "-----BEGIN CERTIFICATE-----\nabc\n-----END CERTIFICATE-----";
const DSN = "postgres://user:pw@172.16.0.6:5432/rpc";

describe("legacyPgConnectionConfig", () => {
  afterEach(() => ["APP_POSTGRES_CA", "APP_POSTGRES_INSECURE", "APP_ENV", "NODE_ENV"].forEach((k) => setEnv(k)));

  it("never hands the DSN to pg, so sslmode cannot override ssl", () => {
    setEnv("APP_POSTGRES_CA", CA);
    const config = legacyPgConnectionConfig(`${DSN}?sslmode=verify-full`);
    assert.ok(!("connectionString" in config));
    assertObjectMatch(config, { host: "172.16.0.6", port: 5432, user: "user", password: "pw", database: "rpc" });
  });

  it("verifies with the CA, with or without sslmode", () => {
    setEnv("APP_POSTGRES_CA", CA);
    const expected = { ca: CA, rejectUnauthorized: true };
    assert.deepStrictEqual(legacyPgConnectionConfig(DSN).ssl, expected);
    assert.deepStrictEqual(legacyPgConnectionConfig(`${DSN}?sslmode=verify-full`).ssl, expected);
  });

  it("fails closed without CA, insecure flag nor sslmode", () => {
    assertThrows(() => legacyPgConnectionConfig(DSN), Error, "APP_POSTGRES_CA or APP_POSTGRES_INSECURE");
    assertThrows(() => legacyPgConnectionConfig(`${DSN}?sslmode=disable`), Error, "APP_POSTGRES_CA");
  });

  it("sslmode without CA uses system roots, still verified", () => {
    assert.deepStrictEqual(legacyPgConnectionConfig(`${DSN}?sslmode=verify-full`).ssl, true);
  });

  it("only skips verification when insecure", () => {
    setEnv("APP_POSTGRES_INSECURE", "true");
    assert.deepStrictEqual(legacyPgConnectionConfig(`${DSN}?sslmode=require`).ssl, { rejectUnauthorized: false });
  });

  it("insecure without sslmode stays plain (local compose, CI)", () => {
    setEnv("APP_POSTGRES_INSECURE", "true");
    assert.deepStrictEqual(legacyPgConnectionConfig(DSN).ssl, false);
  });
});
