import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertThrows } from "@/lib/test/assert.ts";
import { isLuhnValid, isValidSiret, luhnKey } from "./siret.ts";

describe("synthetic / siret", () => {
  it("validates known numbers", () => {
    assert(isLuhnValid("130025265")); // SIREN DINUM
    assert(isValidSiret("13002526500013"));
    assert.ok(!isLuhnValid("130025266"));
    assert.ok(!isValidSiret("13002526500014"));
    assert.ok(!isValidSiret("1300252650001")); // 13 chiffres
    assert.ok(!isLuhnValid("13002526A"));
  });

  it("computes the check digit", () => {
    assert.deepStrictEqual(luhnKey("13002526"), "5");
    assert.deepStrictEqual(luhnKey("1300252650001"), "3");
    for (const base of ["00000001", "00000002", "12345678", "99999999"]) {
      assert(isLuhnValid(base + luhnKey(base)), base);
    }
    assertThrows(() => luhnKey("12A"));
  });
});
