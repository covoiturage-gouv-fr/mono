import { describe, expect, test } from "vitest";
import { BehaviourDataInterface, KeyFiguresDataInterface } from "@/interfaces/observatoire/dataInterfaces";
import { behaviourIndicatorValues, indicatorValues, isMasked, rolesBalance, tileSeverity, variation } from "./indicators";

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
    expect(indicatorValues(kf)).toEqual({
      passagers: 6259,
      personnesVehicule: 2.19,
      primoCovoitureurs: 333,
      distance: 20,
      duree: 26,
      interne: 10,
      co2: 24,
    });
  });

  test("l'API renvoie parfois des nombres en chaîne", () => {
    const raw = { ...kf, new_drivers: "140", new_passengers: "193" } as unknown as KeyFiguresDataInterface;
    expect(indicatorValues(raw).primoCovoitureurs).toBe(333);
  });

  test("part de trajets incités", () => {
    expect(indicatorValues({ ...kf, has_incentive: 2001 }).partIncites).toBe(70);
    expect(indicatorValues(kf).partIncites).toBeUndefined();
  });

  test("aucun passager : moyennes absentes plutôt que NaN", () => {
    const vide = indicatorValues({ ...kf, passengers: 0, journeys: 0 });
    expect(vide.distance).toBeUndefined();
    expect(vide.interne).toBeUndefined();
    expect(indicatorValues({ ...kf, journeys: 0, has_incentive: 0 }).partIncites).toBeUndefined();
  });
});

describe("variation", () => {
  test("comptage : écart relatif arrondi, signe typographique", () => {
    expect(variation("passagers", 6259, 4716)).toEqual({ text: "+33 %", direction: "up", significant: true });
    expect(variation("passagers", 4000, 5000)).toEqual({ text: "−20 %", direction: "down", significant: true });
  });

  test("comptage : stable sous 2 %, peu significatif sous 5 %", () => {
    expect(variation("passagers", 1010, 1000)).toEqual({ text: "=", direction: "stable", significant: false });
    expect(variation("passagers", 1000, 1000)).toEqual({ text: "=", direction: "stable", significant: false });
    expect(variation("passagers", 1030, 1000)?.significant).toBe(false);
  });

  test("comptage : multiplicateur au-delà de +100 %, la référence est affichée à part", () => {
    expect(variation("primoCovoitureurs", 333, 97)?.text).toBe("×3,4");
  });

  test("part en % : écart en points", () => {
    expect(variation("interne", 10, 7)?.text).toBe("+3 pts");
    expect(variation("interne", 10, 9.4)?.text).toBe("+0,6 pt");
    expect(variation("interne", 10, 9.8)).toEqual({ text: "=", direction: "stable", significant: false });
  });

  test("personnes par véhicule : écart absolu, stable sous 0,05", () => {
    expect(variation("personnesVehicule", 2.19, 2.22)).toEqual({ text: "=", direction: "stable", significant: false });
    expect(variation("personnesVehicule", 2.19, 2.1)?.text).toBe("+0,09");
  });

  test("unités km et min : écart absolu avec l'unité", () => {
    expect(variation("distance", 20, 22)).toEqual({ text: "−2 km", direction: "down", significant: true });
    expect(variation("distance", 20, 20.02)).toEqual({ text: "=", direction: "stable", significant: false });
  });

  test("référence absente ou nulle : pas de variation", () => {
    expect(variation("passagers", 10, undefined)).toBeUndefined();
    expect(variation("passagers", 10, 0)).toBeUndefined();
    expect(variation("distance", undefined, 20)).toBeUndefined();
  });
});


describe("primo-covoitureurs", () => {
  test("lit new_users, sans double compte conducteur + passager", () => {
    expect(indicatorValues({ ...kf, new_users: 300 }).primoCovoitureurs).toBe(300);
  });

  test("API sans new_users : somme conducteurs + passagers", () => {
    expect(indicatorValues({ ...kf, new_users: null }).primoCovoitureurs).toBe(333);
  });
});

describe("tileSeverity", () => {
  test("hausse significative en vert, baisse en rouge", () => {
    expect(tileSeverity("passagers", variation("passagers", 6259, 4716))).toBe("success");
    expect(tileSeverity("passagers", variation("passagers", 4000, 5000))).toBe("error");
  });

  test("les parts et la rétention sont colorées aussi", () => {
    expect(tileSeverity("partReguliers", variation("partReguliers", 56, 50))).toBe("success");
    expect(tileSeverity("retention3m", variation("retention3m", 30, 35))).toBe("error");
  });

  test("variation faible ou stable : neutre", () => {
    expect(tileSeverity("passagers", variation("passagers", 1030, 1000))).toBeUndefined();
    expect(tileSeverity("partReguliers", variation("partReguliers", 51, 50))).toBeUndefined();
  });

  test("indicateurs sans sens bon ou mauvais : jamais colorés", () => {
    expect(tileSeverity("distance", variation("distance", 20, 30))).toBeUndefined();
    expect(tileSeverity("interne", variation("interne", 20, 10))).toBeUndefined();
    expect(tileSeverity("equilibre", variation("equilibre", 1.5, 1.1))).toBeUndefined();
  });
});

describe("behaviourIndicatorValues", () => {
  const b: BehaviourDataInterface = {
    year: 2026,
    month: 10,
    type: "epci",
    code: "200040715",
    libelle: "Grenoble-Alpes-Métropole",
    role: "any",
    active_users: 1000,
    new_users: 80,
    new_territory_users: 105,
    regular_users: 560,
    carpools: 9000,
    regular_carpools: 8010,
    carpools_q1: 2,
    carpools_median: 6,
    carpools_q3: 14,
    seniority_median_months: 11,
    seniority_lt_3m: 200,
    seniority_3_6m: 150,
    seniority_6_12m: 200,
    seniority_12_24m: 250,
    seniority_24m_plus: 200,
    cohort_3m_size: 120,
    cohort_3m_retained: 42,
    retention_3m: "0.3500",
  };

  test("dérive les indicateurs de la réponse behaviour", () => {
    expect(behaviourIndicatorValues(b)).toEqual({
      actifs: 1000,
      partReguliers: 56,
      retention3m: 35,
      primoCovoitureurs: 80,
      nouveauxTerritoire: 105,
    });
  });

  test("commune sous le seuil : détail masqué, actifs et primo gardés", () => {
    const v = behaviourIndicatorValues({
      ...b,
      active_users: 4,
      new_territory_users: null,
      regular_users: null,
      regular_carpools: null,
      carpools_median: null,
      seniority_median_months: null,
    });
    expect(v.actifs).toBe(4);
    expect(v.primoCovoitureurs).toBe(80);
    expect(v.partReguliers).toBeUndefined();
    expect(v.nouveauxTerritoire).toBeUndefined();
  });

  test("masqué : détail nul sous le secret statistique", () => {
    expect(isMasked(b)).toBe(false);
    expect(isMasked({ ...b, regular_users: null })).toBe(true);
  });

  test("commune : pas de rétention, valeur absente", () => {
    const v = behaviourIndicatorValues({ ...b, cohort_3m_size: null, cohort_3m_retained: null, retention_3m: null });
    expect(v.retention3m).toBeUndefined();
  });
});

describe("rolesBalance", () => {
  const rows = [
    { role: "any", active_users: 900 },
    { role: "driver", active_users: 400 },
    { role: "passenger", active_users: 600 },
  ] as BehaviourDataInterface[];

  test("passagers actifs par conducteur actif, deux décimales", () => {
    expect(rolesBalance(rows)).toBe(1.5);
  });

  test("sans conducteur ou sans ligne de rôle : absent", () => {
    expect(rolesBalance([rows[0], { ...rows[1], active_users: 0 }, rows[2]])).toBeUndefined();
    expect(rolesBalance([rows[0]])).toBeUndefined();
    expect(rolesBalance(undefined)).toBeUndefined();
  });
});
