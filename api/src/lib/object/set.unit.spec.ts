import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { set } from "#/lib/object/index.ts";

describe("set object helper", () => {
  it("crée le chemin et pose la valeur", () => {
    assert.deepStrictEqual(set({}, "a.b.c", 1), { a: { b: { c: 1 } } });
  });

  for (const path of ["__proto__.polluted", "a.constructor.prototype.polluted", "prototype", ["a", "__proto__"]]) {
    it(`refuse le chemin ${JSON.stringify(path)}`, () => {
      assert.throws(() => set({ a: {} }, path, true), /forbidden/);
      assert.equal(({} as Record<string, unknown>).polluted, undefined);
    });
  }
});
