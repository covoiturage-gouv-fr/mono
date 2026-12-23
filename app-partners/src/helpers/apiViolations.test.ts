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

  it("compare la longueur reçue aux bornes", () => {
    expect(
      violationReason("Expected a string with a length between `3` and `256` but received one with a length of `2`"),
    ).toBe("au moins 3 caractères");
    expect(
      violationReason("Expected a string with a length between `3` and `256` but received one with a length of `100`"),
    ).toBe("valeur invalide");
  });
});

describe("violationReason, messages français", () => {
  it("relaie un message connu avec minuscule initiale", () => {
    expect(violationReason("Le texte ne peut pas commencer par =, +, - ou @")).toBe(
      "le texte ne peut pas commencer par =, +, - ou @",
    );
    expect(violationReason("Opérateurs inconnus : 7, 9")).toBe("opérateurs inconnus : 7, 9");
  });

  it("remplace un message inconnu", () => {
    expect(violationReason("Something internal failed")).toBe("valeur invalide");
    expect(violationReason("Message français inattendu")).toBe("valeur invalide");
  });
});
