import assert from "node:assert/strict";
import { afterEach, describe, it } from "node:test";
import { setEnv } from "#/lib/env/index.ts";
import { PostgresConnection } from "./PostgresConnection.ts";

describe("PostgresConnection config validation", () => {
  afterEach(() => setEnv("APP_POSTGRES_INSECURE"));

  it("accepts an IPv6 literal host", () => {
    setEnv("APP_POSTGRES_INSECURE", "true");
    assert.doesNotThrow(() => new PostgresConnection("postgres://user:pw@[::1]:5432/rpc"));
  });

  it("still rejects a malformed host", () => {
    setEnv("APP_POSTGRES_INSECURE", "true");
    assert.throws(() => new PostgresConnection("postgres://user:pw@exa mple:5432/rpc"));
  });
});
