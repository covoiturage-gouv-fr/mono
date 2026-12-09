import { describe, expect, test } from "vitest";
import { untilMonth, evolutionMarkers } from "./graph";

describe("reperesEvolution", () => {
  test("mois affiché en trait plein, même mois un an avant en pointillé", () => {
    expect(evolutionMarkers("2026-09")).toEqual([
      { label: "Septembre 2025", caption: "sept. 2025", legend: "Même mois l’an dernier", color: "#6a6af4", dashed: true },
      { label: "Septembre 2026", caption: "sept. 2026", legend: "Mois affiché", color: "#000091", dashed: false },
    ]);
  });

  test("abréviations françaises", () => {
    expect(evolutionMarkers("2026-07").map((r) => r.caption)).toEqual(["juil. 2025", "juil. 2026"]);
  });
});

describe("jusquAuMois", () => {
  test("écarte les mois postérieurs au dernier mois consolidé (mois en cours)", () => {
    const rows = [
      { year: 2026, month: 11, journeys: 1 },
      { year: 2026, month: 10, journeys: 2 },
      { year: 2025, month: 12, journeys: 3 },
    ];
    expect(untilMonth(rows, "2026-10")).toEqual(rows.slice(1));
  });
});
