import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { get } from "#/lib/object/index.ts";

describe("get object helper", () => {
  it("should get value from object", () => {
    const obj = { a: { b: { c: 1 } } };
    assert.deepStrictEqual(get(obj, "a.b.c"), 1);
  });

  it("should get object from object", () => {
    const obj = { a: { b: { c: 1 } } };
    assert.deepStrictEqual(get(obj, "a.b"), { c: 1 });
  });

  it("should get value from indexed array", () => {
    const obj = { a: { b: { c: [1, 2, 3] } } };
    assert.deepStrictEqual(get(obj, "a.b.c.1"), 2);
  });

  it("should return default value if not found", () => {
    const obj = { a: { b: { c: 1 } } };
    assert.deepStrictEqual(get(obj, "a.b.d", 2), 2);
  });

  it("should return value from an array of objects", () => {
    const obj = { a: [{ b: 1 }, { b: 2 }] };
    assert.deepStrictEqual(get(obj, "a.1.b"), 2);
  });

  it("should return value from an array of objects at root level", () => {
    const arr = [{ b: 1 }, { b: 2 }];
    assert.deepStrictEqual(get(arr, "0.b"), 1);
    assert.deepStrictEqual(get(arr, "1.b"), 2);
  });

  it("should return default value if the obj is null or undefined", () => {
    assert.deepStrictEqual(get(null, "a.b.c", 2), 2);
    assert.deepStrictEqual(get(undefined, "a.b.c", 2), 2);
  });

  it("should return null or undefined if the path ends and the value is null", () => {
    const obj = { a: { b: null, c: undefined } };
    assert.deepStrictEqual(get(obj, "a.b"), null);
    assert.deepStrictEqual(get(obj, "a.c"), undefined);
    assert.deepStrictEqual(get(obj, "a.d", 2), 2);
  });

  it("should return undefined as defaultValue if the defaultValue is not provided", () => {
    const obj = { a: { b: 1 } };
    assert.deepStrictEqual(get(obj, "a.b"), 1);
    assert.deepStrictEqual(get(obj, "a.c", 2), 2);
    assert.deepStrictEqual(get(obj, "a.d"), undefined);
  });
});
