import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { InvalidArgumentError } from "commander";
import { coerceDate, coerceInt, coerceIntList } from "./coerce.ts";

describe("coerce integer", () => {
  it("parses integers", () => {
    assert.deepStrictEqual(coerceInt("7"), 7);
    assert.deepStrictEqual(coerceInt("-2"), -2);
  });

  it("rejects integers beyond the safe range", () => {
    for (const s of ["9007199254740993", "-9007199254740993", "1".repeat(30)]) {
      assertThrows(() => coerceInt(s), InvalidArgumentError, "Not an integer");
    }
  });

  it("rejects non numeric input", () => {
    for (const s of ["abc", "2abc", "1.5", ""]) {
      assertThrows(() => coerceInt(s), InvalidArgumentError, "Not an integer");
    }
  });
});

describe("coerce integer list", () => {
  it("comma separated ok", () => {
    assert.deepStrictEqual(coerceIntList("1,2,3"), [1, 2, 3]);
  });

  it("remove non numbers", () => {
    assert.deepStrictEqual(coerceIntList("1,2,3,a,b,c"), [1, 2, 3]);
  });

  it("float to int", () => {
    assert.deepStrictEqual(coerceIntList("1.1,2.2,3.3"), [1, 2, 3]);
  });

  it("drops integers beyond the safe range", () => {
    assert.deepStrictEqual(coerceIntList("1,9007199254740993,2"), [1, 2]);
  });

  it("single number", () => {
    assert.deepStrictEqual(coerceIntList("1"), [1]);
  });

  it("empty list", () => {
    assert.deepStrictEqual(coerceIntList("NaN"), []);
  });

  it("hexa is ok", () => {
    assert.deepStrictEqual(coerceIntList("0x10, 0x20"), [16, 32]);
  });
});

describe("coerce date", () => {
  it("YYYY-MM-DD UTC", () => {
    assert.deepStrictEqual(coerceDate("2023-01-01"), new Date("2023-01-01T00:00:00Z"));
  });

  it("YYYY-MM-DDTHH:MM:SSZ", () => {
    assert.deepStrictEqual(
      coerceDate("2023-01-01T00:00:00Z"),
      new Date("2023-01-01T00:00:00Z"),
    );
  });

  it("YYYY-MM-DDTHH:MM:SS+0100", () => {
    assert.deepStrictEqual(
      coerceDate("2023-01-01T00:00:00+0100"),
      new Date("2023-01-01T00:00:00+0100"),
    );
  });

  it("null if not a date", () => {
    assert.deepStrictEqual(coerceDate("abc"), null);
    assert.deepStrictEqual(coerceDate("1234567890"), null);
  });
});
