import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { omit, pick } from "./index.ts";

describe("object:pick/omit", () => {
  const obj = { a: 1, b: "x", c: null, d: undefined };

  it("pick garde les clés demandées", () => {
    assert.deepStrictEqual(pick(obj, ["a", "c"]), { a: 1, c: null });
  });

  it("pick ignore les clés absentes et garde les valeurs undefined présentes", () => {
    assert.deepStrictEqual(pick(obj, ["d"]), { d: undefined });
    assert.deepStrictEqual(Object.keys(pick(obj, ["d"])), ["d"]);
    assert.deepStrictEqual(pick(obj as Record<string, unknown>, ["zz"]) as unknown, {});
    assert.deepStrictEqual(pick(obj, []), {});
  });

  it("omit retire les clés demandées", () => {
    assert.deepStrictEqual(omit(obj, ["a", "c"]), { b: "x", d: undefined });
    assert.deepStrictEqual(omit(obj, []), obj);
  });

  it("ne modifie pas l'objet source", () => {
    const src = { a: 1, b: 2 };
    omit(src, ["a"]);
    pick(src, ["a"]);
    assert.deepStrictEqual(src, { a: 1, b: 2 });
  });
});
