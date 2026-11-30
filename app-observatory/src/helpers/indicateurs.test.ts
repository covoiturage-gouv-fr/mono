import { describe, expect, test } from "vitest";
import { KeyFiguresDataInterface } from "@/interfaces/observatoire/dataInterfaces";
import { valeursIndicateurs, variation } from "./indicateurs";

const kf: KeyFiguresDataInterface = {
  territory: "35238",
  l_territory: "Rennes",
  passengers: 6259,
  distance: 125180,
  duration: 162734,
  journeys: 2858,
  intra_journeys: 286,
  occupation_rate: 2.19,
  new_drivers: 140,
  new_passengers: 193,
  direction: "both",
};

describe("valeursIndicateurs", () => {
  test("dérive les indicateurs de la réponse keyfigures", () => {
    expect(valeursIndicateurs(kf)).toEqual({
      passagers: 6259,
      personnesVehicule: 2.19,
      nouveaux: 333,
      primoConducteurs: 140,
      primoPassagers: 193,
      distance: 20,
      duree: 26,
      interne: 10,
      co2: 24,
    });
  });

  test("l'API renvoie parfois des nombres en chaîne", () => {
    const raw = { ...kf, new_drivers: "140", new_passengers: "193" } as unknown as KeyFiguresDataInterface;
    expect(valeursIndicateurs(raw).nouveaux).toBe(333);
  });

  test("aucun passager : moyennes absentes plutôt que NaN", () => {
    const vide = valeursIndicateurs({ ...kf, passengers: 0, journeys: 0 });
    expect(vide.distance).toBeUndefined();
    expect(vide.duree).toBeUndefined();
    expect(vide.interne).toBeUndefined();
  });
});

describe("variation", () => {
  test("comptage : écart relatif arrondi, signe typographique", () => {
    expect(variation("passagers", 6259, 4716)).toEqual({ texte: "+33 %", sens: "hausse", significatif: true });
    expect(variation("passagers", 4000, 5000)).toEqual({ texte: "−20 %", sens: "baisse", significatif: true });
  });

  test("comptage : stable sous 2 %, peu significatif sous 5 %", () => {
    expect(variation("passagers", 1010, 1000)).toEqual({ texte: "=", sens: "stable", significatif: false });
    expect(variation("passagers", 1000, 1000)).toEqual({ texte: "=", sens: "stable", significatif: false });
    expect(variation("passagers", 1030, 1000)?.significatif).toBe(false);
  });

  test("comptage : multiplicateur au-delà de +100 %, la référence est affichée à part", () => {
    expect(variation("nouveaux", 333, 97)?.texte).toBe("×3,4");
  });

  test("part en % : écart en points", () => {
    expect(variation("interne", 10, 7)?.texte).toBe("+3 pts");
    expect(variation("interne", 10, 9.4)?.texte).toBe("+0,6 pt");
    expect(variation("interne", 10, 9.8)).toEqual({ texte: "=", sens: "stable", significatif: false });
  });

  test("personnes par véhicule : écart absolu, stable sous 0,05", () => {
    expect(variation("personnesVehicule", 2.19, 2.22)).toEqual({ texte: "=", sens: "stable", significatif: false });
    expect(variation("personnesVehicule", 2.19, 2.1)?.texte).toBe("+0,09");
  });

  test("unités km et min : écart absolu avec l'unité", () => {
    expect(variation("distance", 20, 22)).toEqual({ texte: "−2 km", sens: "baisse", significatif: true });
    expect(variation("distance", 20, 20.02)).toEqual({ texte: "=", sens: "stable", significatif: false });
  });

  test("référence absente ou nulle : pas de variation", () => {
    expect(variation("passagers", 10, undefined)).toBeUndefined();
    expect(variation("passagers", 10, 0)).toBeUndefined();
    expect(variation("distance", undefined, 20)).toBeUndefined();
  });
});

