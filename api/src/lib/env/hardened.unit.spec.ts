import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { env_or_fail_unless_shadow, isHardenedEnv, isShadowEnv } from "./hardened.ts";
import { EnvNotFoundException } from "./index.ts";
import { assertThrows } from "#/lib/test/assert.ts";

describe("isHardenedEnv", () => {
  it("production, démo et shadow, sur NODE_ENV ou APP_ENV", () => {
    assert.ok(isHardenedEnv({ NODE_ENV: "production" }));
    assert.ok(isHardenedEnv({ NODE_ENV: "test", APP_ENV: "demo" }));
    assert.ok(isHardenedEnv({ APP_ENV: "shadow" }));
    assert.ok(isHardenedEnv({ NODE_ENV: "shadow", APP_ENV: "local" }));
  });
  it("faux hors de ces environnements", () => {
    assert.ok(!isHardenedEnv({ NODE_ENV: "test", APP_ENV: "local" }));
    assert.ok(!isHardenedEnv({ APP_ENV: "recette" }));
    assert.ok(!isHardenedEnv({}));
  });
});

describe("isShadowEnv", () => {
  it("APP_ENV=shadow uniquement", () => {
    assert.ok(isShadowEnv({ NODE_ENV: "production", APP_ENV: "shadow" }));
    assert.ok(!isShadowEnv({ NODE_ENV: "production", APP_ENV: "production" }));
    assert.ok(!isShadowEnv({ NODE_ENV: "shadow" }));
    assert.ok(!isShadowEnv({}));
  });
});

describe("env_or_fail_unless_shadow", () => {
  it("renvoie la valeur quand elle existe", () => {
    assert.deepStrictEqual(env_or_fail_unless_shadow("K", { K: "v" }), "v");
    assert.deepStrictEqual(env_or_fail_unless_shadow("K", { K: "", APP_ENV: "production" }), "");
  });
  it("absente : chaîne vide en shadow, erreur ailleurs", () => {
    assert.deepStrictEqual(env_or_fail_unless_shadow("K", { APP_ENV: "shadow" }), "");
    assertThrows(() => env_or_fail_unless_shadow("K", { APP_ENV: "production" }), EnvNotFoundException, "K");
    assertThrows(() => env_or_fail_unless_shadow("K", {}), EnvNotFoundException, "K");
  });
});
