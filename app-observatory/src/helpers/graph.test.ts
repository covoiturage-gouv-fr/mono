import { describe, expect, test } from "vitest";
import { jusquAuMois, reperesEvolution } from "./graph";

describe("reperesEvolution", () => {
  test("mois affiché en trait plein, même mois un an avant en pointillé", () => {
    expect(reperesEvolution("2026-09")).toEqual([
      { label: "Septembre 2025", etiquette: "sept. 2025", legende: "Même mois l’an dernier", couleur: "#6a6af4", pointille: true },
      { label: "Septembre 2026", etiquette: "sept. 2026", legende: "Mois affiché", couleur: "#000091", pointille: false },
    ]);
  });

  test("abréviations françaises", () => {
    expect(reperesEvolution("2026-07").map((r) => r.etiquette)).toEqual(["juil. 2025", "juil. 2026"]);
  });
});

describe("jusquAuMois", () => {
  test("écarte les mois postérieurs au dernier mois consolidé (mois en cours)", () => {
    const lignes = [
      { year: 2026, month: 11, journeys: 1 },
      { year: 2026, month: 10, journeys: 2 },
      { year: 2025, month: 12, journeys: 3 },
    ];
    expect(jusquAuMois(lignes, "2026-10")).toEqual(lignes.slice(1));
  });
});
