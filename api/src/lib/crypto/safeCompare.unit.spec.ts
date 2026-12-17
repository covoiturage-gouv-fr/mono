import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { safeCompare } from "./safeCompare.ts";

describe("safeCompare", () => {
  it("returns true for identical strings", () => {
    assert.deepStrictEqual(safeCompare("abc123", "abc123"), true);
  });
  it("returns false for different strings of same length", () => {
    assert.deepStrictEqual(safeCompare("abc123", "abc124"), false);
  });
  it("returns false for different lengths", () => {
    assert.deepStrictEqual(safeCompare("abc", "abcd"), false);
  });
  it("returns false for empty vs non-empty", () => {
    assert.deepStrictEqual(safeCompare("", "a"), false);
  });
  it("returns false when an input is not a string", () => {
    assert.deepStrictEqual(safeCompare(undefined as unknown as string, "a"), false);
    assert.deepStrictEqual(safeCompare("a", 1 as unknown as string), false);
  });
});
