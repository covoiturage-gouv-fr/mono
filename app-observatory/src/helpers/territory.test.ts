import { describe, expect, it } from "vitest";
import { territoryInfoUrl, territoryLevels, TerritoryInfo } from "./territory";

const bernin: TerritoryInfo = {
  type: "com",
  code: "38039",
  libelle: "Bernin",
  pop: 3000,
  surface: 8,
  parents: [
    { type: "epci", code: "200018166", libelle: "CC Le Grésivaudan" },
    { type: "aom", code: "AOM1", libelle: "SMMAG" },
    { type: "dep", code: "38", libelle: "Isère" },
    { type: "reg", code: "84", libelle: "Auvergne-Rhône-Alpes" },
    { type: "country", code: "XXXXX", libelle: "France" },
  ],
};

describe("territoryInfoUrl", () => {
  it("encode code et type", () => {
    expect(territoryInfoUrl("38039", "com")).toMatch(/\/territory\?code=38039&type=com$/);
  });
});

describe("territoryLevels", () => {
  it("va du territoire au pays, AOM comprise", () => {
    expect(territoryLevels("com", "38039", "Bernin", bernin)).toEqual([
      { type: "com", code: "38039", libelle: "Bernin", label: "Commune", current: true },
      { type: "epci", code: "200018166", libelle: "CC Le Grésivaudan", label: "Intercommunalité", current: false },
      { type: "aom", code: "AOM1", libelle: "SMMAG", label: "AOM", current: false },
      { type: "dep", code: "38", libelle: "Isère", label: "Département", current: false },
      { type: "reg", code: "84", libelle: "Auvergne-Rhône-Alpes", label: "Région", current: false },
      { type: "country", code: "XXXXX", libelle: "France", label: "Pays", current: false },
    ]);
  });

  it("garde le territoire courant seul tant que ses parents ne sont pas chargés", () => {
    expect(territoryLevels("dep", "38", "Isère", undefined)).toEqual([
      { type: "dep", code: "38", libelle: "Isère", label: "Département", current: true },
    ]);
  });

  it("nomme arrondissement une commune dont le premier parent est une commune", () => {
    const paris15: TerritoryInfo = {
      type: "com",
      code: "75115",
      libelle: "Paris 15e Arrondissement",
      pop: null,
      surface: null,
      parents: [{ type: "com", code: "75056", libelle: "Paris" }],
    };
    const levels = territoryLevels("com", "75115", "Paris 15e", paris15);
    expect(levels.map((l) => l.label)).toEqual(["Arrondissement", "Commune"]);
  });

  it("ignore la réponse d'un autre territoire, encore en mémoire pendant le chargement", () => {
    expect(territoryLevels("dep", "38", "Isère", bernin)).toEqual([
      { type: "dep", code: "38", libelle: "Isère", label: "Département", current: true },
    ]);
  });

  it("préfère le libellé de l'API au nom passé", () => {
    expect(territoryLevels("com", "38039", "…", bernin)[0].libelle).toBe("Bernin");
  });
});
