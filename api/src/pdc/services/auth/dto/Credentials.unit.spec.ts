import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { validate } from "#/lib/superstruct/index.ts";
import { CreateCredentialsParams } from "./Credentials.ts";

const label = (v: unknown) => validate({ operator_id: 1, label: v }, CreateCredentialsParams, { coerce: true });

describe("CreateCredentialsParams.label", () => {
  it("is optional", () => {
    assert.deepStrictEqual(validate({ operator_id: 1 }, CreateCredentialsParams, { coerce: true })[0], undefined);
  });

  it("is trimmed", () => assert.deepStrictEqual(label("  Prod ")[1]?.label, "Prod"));

  it("becomes null when empty or blank", () => {
    assert.deepStrictEqual(label("")[1]?.label, null);
    assert.deepStrictEqual(label("   ")[1]?.label, null);
  });

  it("accepts 100 characters and rejects 101", () => {
    assert.deepStrictEqual(label("a".repeat(100))[0], undefined);
    assert.deepStrictEqual(label("a".repeat(101))[0] === undefined, false);
  });

  it("rejects a non-string", () => assert.deepStrictEqual(label(42)[0] === undefined, false));

  it("rejects control and bidi characters", () => {
    for (const c of ["\u0000", "\n", "\u007F", "‮", "⁦"]) {
      assert.deepStrictEqual(label(`a${c}b`)[0] === undefined, false, JSON.stringify(c));
    }
    assert.deepStrictEqual(label("Clé « prod » — 2026")[0], undefined);
  });
});
