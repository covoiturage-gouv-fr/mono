import assert from "node:assert/strict";
import { it } from "node:test";
import { currency } from "./currency.ts";

it("should work", () => {
  assert.deepStrictEqual(currency("10.1"), "10,10");
  assert.deepStrictEqual(currency("not_a_number"), "0,00");
});
