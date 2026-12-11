import { violationReason } from "@/helpers/apiViolations";
import { describe, expect, it } from "vitest";

describe("violationReason, tailles", () => {
  it("donne la borne d'un texte trop long", () => {
    expect(
      violationReason("Expected a string with a length between 0 and 256 but received one with a length of 300"),
    ).toBe("256 caractères maximum");
    expect(
      violationReason("Expected a string with a length between `0` and `256` but received one with a length of `300`"),
    ).toBe("256 caractères maximum");
  });

  it("signale un texte vide quand la borne basse est 1", () => {
    expect(
      violationReason("Expected a string with a length between `1` and `256` but received one with a length of `0`"),
    ).toBe("valeur requise");
  });

  it("donne la borne d'une liste trop longue", () => {
    expect(
      violationReason("Expected a array with a length between `0` and `10` but received one with a length of `11`"),
    ).toBe("10 valeurs maximum");
  });

  it("garde la liste vide", () => {
    expect(
      violationReason("Expected a array with a length between `1` and `10` but received one with a length of `0`"),
    ).toBe("au moins une valeur requise");
  });

  it("garde « texte attendu » pour un autre type", () => {
    expect(violationReason("Expected a string, but received: 1")).toBe("texte attendu");
  });
});
