import { assertEquals, assertThrows } from "dep:assert";
import { afterEach, describe, it } from "dep:testing-bdd";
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
    assertEquals(env(K), "a");
    setEnv(K, "");
    assertEquals(env(K), undefined);
    setEnv(K, "b");
    setEnv(K);
    assertEquals(env(K), undefined);
  });

  it("env_or_int parses integers and falls back on non-numeric or missing", () => {
    assertEquals(env_or_int(K, 7), 7);
    setEnv(K, "42");
    assertEquals(env_or_int(K, 7), 42);
    setEnv(K, "abc");
    assertEquals(env_or_int(K, 7), 7);
    setEnv(K, "12px");
    assertEquals(env_or_int(K, 7), 12);
  });

  it("env_or_false is true only for the exact string 'true'", () => {
    assertEquals(env_or_false(K), false);
    setEnv(K, "TRUE");
    assertEquals(env_or_false(K), false);
    setEnv(K, "1");
    assertEquals(env_or_false(K), false);
    setEnv(K, "true");
    assertEquals(env_or_false(K), true);
  });

  it("env_or_true defaults to true and is false for anything but 'true'", () => {
    assertEquals(env_or_true(K), true);
    setEnv(K, "false");
    assertEquals(env_or_true(K), false);
    setEnv(K, "1");
    assertEquals(env_or_true(K), false);
    setEnv(K, "true");
    assertEquals(env_or_true(K), true);
  });

  it("env_or_fail returns the value, the fallback, or throws", () => {
    assertThrows(() => env_or_fail(K), EnvNotFoundException, `Env key '${K}' not found`);
    assertEquals(env_or_fail(K, "fb"), "fb");
    setEnv(K, "v");
    assertEquals(env_or_fail(K, "fb"), "v");
  });

  it("env_or_default returns the first defined key or the fallback", () => {
    assertEquals(env_or_default(K, "fb"), "fb");
    setEnv(K2, "second");
    assertEquals(env_or_default([K, K2], "fb"), "second");
    setEnv(K, "first");
    assertEquals(env_or_default([K, K2], "fb"), "first");
  });
});
