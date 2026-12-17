import assert from "node:assert/strict";
import { afterEach, describe, it } from "node:test";
import { assertThrows } from "@/lib/test/assert.ts";
import {
  env,
  env_or_default,
  env_or_fail,
  env_or_false,
  env_or_int,
  env_or_true,
  EnvNotFoundException,
  setEnv,
} from "./index.ts";

const K = "RPC_ENV_UNIT_SPEC";
const K2 = "RPC_ENV_UNIT_SPEC_2";

describe("lib/env", () => {
  afterEach(() => {
    setEnv(K);
    setEnv(K2);
  });

  it("setEnv sets, then unsets on empty or missing value", () => {
    setEnv(K, "a");
    assert.deepStrictEqual(env(K), "a");
    setEnv(K, "");
    assert.deepStrictEqual(env(K), undefined);
    setEnv(K, "b");
    setEnv(K);
    assert.deepStrictEqual(env(K), undefined);
  });

  it("env_or_int parses integers and falls back on non-numeric or missing", () => {
    assert.deepStrictEqual(env_or_int(K, 7), 7);
    setEnv(K, "42");
    assert.deepStrictEqual(env_or_int(K, 7), 42);
    setEnv(K, "abc");
    assert.deepStrictEqual(env_or_int(K, 7), 7);
    setEnv(K, "12px");
    assert.deepStrictEqual(env_or_int(K, 7), 12);
  });

  it("env_or_false is true only for the exact string 'true'", () => {
    assert.deepStrictEqual(env_or_false(K), false);
    setEnv(K, "TRUE");
    assert.deepStrictEqual(env_or_false(K), false);
    setEnv(K, "1");
    assert.deepStrictEqual(env_or_false(K), false);
    setEnv(K, "true");
    assert.deepStrictEqual(env_or_false(K), true);
  });

  it("env_or_true defaults to true and is false for anything but 'true'", () => {
    assert.deepStrictEqual(env_or_true(K), true);
    setEnv(K, "false");
    assert.deepStrictEqual(env_or_true(K), false);
    setEnv(K, "1");
    assert.deepStrictEqual(env_or_true(K), false);
    setEnv(K, "true");
    assert.deepStrictEqual(env_or_true(K), true);
  });

  it("env_or_fail returns the value, the fallback, or throws", () => {
    assertThrows(() => env_or_fail(K), EnvNotFoundException, `Env key '${K}' not found`);
    assert.deepStrictEqual(env_or_fail(K, "fb"), "fb");
    setEnv(K, "v");
    assert.deepStrictEqual(env_or_fail(K, "fb"), "v");
  });

  it("env_or_default returns the first defined key or the fallback", () => {
    assert.deepStrictEqual(env_or_default(K, "fb"), "fb");
    setEnv(K2, "second");
    assert.deepStrictEqual(env_or_default([K, K2], "fb"), "second");
    setEnv(K, "first");
    assert.deepStrictEqual(env_or_default([K, K2], "fb"), "first");
  });
});
