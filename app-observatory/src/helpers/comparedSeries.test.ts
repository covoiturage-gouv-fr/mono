import { describe, expect, it } from "vitest";
import { CompareEntry } from "./compare";
import { alignOn, curveReferences, monthlySeries, shares, toIndex } from "./comparedSeries";

const entry = (type: CompareEntry["type"], label: string): CompareEntry => ({
  type,
  code: label,
  libelle: label,
  label,
  pop: null,
  keyfigures: null,
  behaviour: null,
  mobpro: null,
});

describe("curveReferences", () => {
  it("garde la référence la plus proche et la France", () => {
    const entries = [entry("com", "Territoire"), entry("epci", "EPCI"), entry("dep", "Département"), entry("country", "France")];
    expect(curveReferences(entries).map((e) => e.label)).toEqual(["EPCI", "France"]);
  });

  it("ne double pas la France quand elle est la seule référence", () => {
    expect(curveReferences([entry("reg", "Territoire"), entry("country", "France")]).map((e) => e.label)).toEqual(["France"]);
  });

  it("aucune référence pour la France", () => {
    expect(curveReferences([entry("country", "Territoire")])).toEqual([]);
  });
});

describe("monthlySeries", () => {
  it("remet les mois dans l'ordre et s'arrête au mois affiché", () => {
    const rows = [
      { year: 2026, month: 10, passengers: 30 },
      { year: 2026, month: 9, passengers: 20 },
      { year: 2026, month: 8, passengers: "10" },
    ];
    expect(monthlySeries(rows, "passengers", "2026-09")).toEqual({ labels: ["Août 2026", "Septembre 2026"], values: [10, 20] });
  });

  it("valeur absente → NaN", () => {
    expect(monthlySeries([{ year: 2025, month: 12, x: null }], "x", "2026-01").values).toEqual([NaN]);
  });
});

describe("alignOn", () => {
  it("range une autre série sur les mois du territoire", () => {
    expect(alignOn(["A", "B", "C"], { labels: ["B", "C", "D"], values: [2, 3, 4] })).toEqual([NaN, 2, 3]);
  });
});

describe("toIndex", () => {
  it("base 100 au premier mois commun à toutes les séries", () => {
    expect(toIndex([
      [NaN, 50, 75],
      [10, 20, 30],
    ])).toEqual([
      [NaN, 100, 150],
      [NaN, 100, 150],
    ]);
  });

  it("une valeur nulle ne sert pas de base", () => {
    expect(toIndex([[0, 4, 2]])).toEqual([[NaN, 100, 50]]);
  });

  it("sans mois commun, rien n'est tracé", () => {
    expect(toIndex([[1, NaN], [NaN, 1]])).toEqual([[NaN, NaN], [NaN, NaN]]);
  });
});

describe("shares", () => {
  it("parts du total en %", () => {
    expect(shares([1, 1, 2])).toEqual([25, 25, 50]);
  });

  it("total nul → NaN", () => {
    expect(shares([0, 0])).toEqual([NaN, NaN]);
  });
});
