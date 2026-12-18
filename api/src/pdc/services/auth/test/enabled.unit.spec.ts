import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { isTestAuthEnabled } from "./enabled.ts";

describe("isTestAuthEnabled", () => {
  it("is off by default", () => assert.deepStrictEqual(isTestAuthEnabled("local", false), false));
  it("is on with flag in local", () => assert.deepStrictEqual(isTestAuthEnabled("local", true), true));
  it("is on with flag in test and ci", () => {
    assert.deepStrictEqual(isTestAuthEnabled("test", true), true);
    assert.deepStrictEqual(isTestAuthEnabled("ci", true), true);
  });
  it("refuses flag in production", () => assert.deepStrictEqual(isTestAuthEnabled("production", true), false));
  it("refuses flag in demo", () => assert.deepStrictEqual(isTestAuthEnabled("demo", true), false));
  it("refuses flag in shadow", () => assert.deepStrictEqual(isTestAuthEnabled("shadow", true), false));
  // Liste blanche : un environnement inconnu n'ouvre pas la route, même sans être listé comme interdit.
  it("refuses flag in an unknown env", () => {
    assert.deepStrictEqual(isTestAuthEnabled("staging", true), false);
    assert.deepStrictEqual(isTestAuthEnabled("preview", true), false);
    assert.deepStrictEqual(isTestAuthEnabled("", true), false);
  });
  it("refuses flag when any of several envs is not allowed", () => {
    assert.deepStrictEqual(isTestAuthEnabled(["local", "production"], true), false);
    assert.deepStrictEqual(isTestAuthEnabled(["local", "staging"], true), false);
    assert.deepStrictEqual(isTestAuthEnabled(["local", "local"], true), true);
  });
  it("refuses an empty env list", () => assert.deepStrictEqual(isTestAuthEnabled([], true), false));
});
