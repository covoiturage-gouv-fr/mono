import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { listLimit, listQuery } from "./ListJourneyAction.ts";

describe("listLimit", () => {
  it("defaults to 50", () => {
    assert.deepStrictEqual(listLimit(undefined), 50);
    assert.deepStrictEqual(listLimit(0), 50);
  });

  it("keeps a limit up to 1000", () => {
    assert.deepStrictEqual(listLimit(1), 1);
    assert.deepStrictEqual(listLimit(1000), 1000);
  });

  it("caps a larger limit at 1000 (v3.4 and earlier)", () => {
    assert.deepStrictEqual(listLimit(1001), 1000);
    assert.deepStrictEqual(listLimit(100_000), 1000);
  });
});

describe("listQuery", () => {
  it("lit limit et offset décimaux", () => {
    assert.deepStrictEqual(listQuery({ status: "ok", limit: "10", offset: "0" }), { status: "ok", limit: 10, offset: 0 });
  });

  it("transmet tel quel un entier mal écrit : la validation le refuse (400)", () => {
    for (const v of ["10abc", "1e3", "-1", "0x10", "", ["1", "2"]]) {
      assert.deepStrictEqual(listQuery({ limit: v, offset: v }), { limit: v, offset: v });
    }
  });
});
