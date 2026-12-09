import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { isAtLeast } from "./isAtLeast.ts";

describe("isAtLeast", () => {
  it("vrai quand la plage commence au minimum ou après", () => {
    for (const r of [">=3.5.0 <3.6.0", ">=3.6.0 <3.7.0", "3.5.0", "3.6.0", ">=3.5.0 <3.7.0"]) {
      assertEquals(isAtLeast(r, "3.5.0"), true, r);
    }
    assertEquals(isAtLeast(">=3.6.0 <3.7.0", "3.6.0"), true);
  });

  it("faux quand la plage couvre une version plus ancienne", () => {
    for (
      const r of [">=3.4.0 <3.5.0", ">=3.0.0 <4.0.0", ">=3.3.0 <3.4.0", "*", "", "3.x", undefined, "n'importe quoi"]
    ) {
      assertEquals(isAtLeast(r, "3.5.0"), false, String(r));
    }
    for (const r of [">=3.5.0 <3.6.0", ">=3.4.0 <3.5.0", ">=3.0.0 <4.0.0", "*", ""]) {
      assertEquals(isAtLeast(r, "3.6.0"), false, r);
    }
  });
});
