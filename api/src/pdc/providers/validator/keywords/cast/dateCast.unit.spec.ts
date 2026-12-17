import assert from "node:assert/strict";
import { it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";

import { dateCast } from "./dateCast.ts";

it("converts date full ISO", () => {
  assert.deepStrictEqual(
    dateCast()("2019-01-01T00:00:00Z").toISOString(),
    new Date("2019-01-01T00:00:00Z").toISOString(),
  );
  assert.deepStrictEqual(
    dateCast(true)("2019-01-01T00:00:00Z").toISOString(),
    new Date("2019-01-01T00:00:00Z").toISOString(),
  );
});

it("converts date Y-m-d", () => {
  assert.deepStrictEqual(
    dateCast()("2019-01-01").toISOString(),
    new Date("2019-01-01").toISOString(),
  );
  const err1 = assertThrows(() => dateCast(true)("2019-01-01"));
  assert(err1 instanceof Error);
  assert.deepStrictEqual(err1.message, "Invalid Date format");
  const err2 = assertThrows(() => dateCast(true)(1));
  assert(err2 instanceof Error);
  assert.deepStrictEqual(err2.message, "Invalid Date format");
});

it("fails string", () => {
  assertThrows(
    () => dateCast()("not_a_date"),
  );
});

it("fails null", () => {
  assertThrows(() => dateCast()(null as unknown as string));
});

it("fails undefined", () => {
  assertThrows(
    () => dateCast()(undefined as unknown as string),
  );
});
