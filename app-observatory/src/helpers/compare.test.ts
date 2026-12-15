import { describe, expect, it } from "vitest";
import { CompareEntry, compareUrl, entryValues, referenceLine, territoryValues, tileHelp } from "./compare";

const entry = (over: Partial<CompareEntry> & Pick<CompareEntry, "type" | "label">): CompareEntry => ({
  code: "x",
  libelle: "X",
  pop: 100_000,
  keyfigures: null,
  behaviour: null,
  mobpro: null,
  ...over,
});

const mobpro = (car_workers: number, car_share: number) => ({ workers: car_workers / (car_share / 100), car_workers, car_share });

const kf = (passengers: number, journeys: number, occupation_rate: number, distance = 0, trips: number | null = journeys) =>
  ({ passengers, journeys, trips, occupation_rate, distance, duration: 0, intra_journeys: 0, has_incentive: 0 }) as unknown as CompareEntry["keyfigures"];

const ENTRIES: CompareEntry[] = [
  entry({ type: "com", label: "Territoire", libelle: "Grenoble", pop: 150_000, keyfigures: kf(4500, 3000, 1.5, 90_000) }),
  entry({ type: "epci", label: "EPCI", pop: 450_000, keyfigures: kf(9000, 6000, 1.48) }),
  entry({ type: "dep", label: "Département", pop: 1_300_000, keyfigures: kf(26000, 18000, 1.44) }),
  entry({ type: "country", label: "France", pop: 68_000_000, keyfigures: kf(1_020_000, 700_000, 1.46, 25_500_000) }),
];

describe("compareUrl", () => {
  it("territoire et période de la vue", () => {
    expect(compareUrl("38185", "com", "2026-T3")).toMatch(/\/compare\?code=38185&type=com&year=2026&trimester=3$/);
    expect(compareUrl("38185", "com", undefined)).toBeNull();
  });
});

describe("entryValues", () => {
  it("rapporte les volumes à 1 000 habitants", () => {
    expect(entryValues(ENTRIES[0]).passagersHab).toBe(30);
    expect(entryValues(entry({ type: "com", label: "T", pop: 0, keyfigures: kf(10, 5, 1.5) })).passagersHab).toBeUndefined();
  });
});

describe("referenceLine", () => {
  it("un taux se compare à la maille supérieure seule", () => {
    expect(referenceLine("personnesVehicule", ENTRIES)).toBe("EPCI 1,48");
  });

  it("distance et durée face à la France seule", () => {
    expect(referenceLine("distance", ENTRIES)).toBe("France 25 km");
  });

  it("un volume brut ne se compare pas", () => {
    expect(referenceLine("passagers", ENTRIES)).toBeUndefined();
    expect(referenceLine("interne", ENTRIES)).toBeUndefined();
  });

  it("sans référence chiffrée, pas de ligne", () => {
    expect(referenceLine("partReguliers", ENTRIES)).toBeUndefined();
    expect(referenceLine("personnesVehicule", ENTRIES.slice(0, 1))).toBeUndefined();
  });
});

const WITH_MOBPRO = ENTRIES.map((e, i) => ({ ...e, mobpro: [mobpro(30_000, 55.2), mobpro(60_000, 60.1), mobpro(250_000, 70), mobpro(15_000_000, 70.3)][i] }));

describe("tuiles rapportées à la population", () => {
  it("équivalent navetteurs pour 1 000 actifs en voiture face à la maille supérieure", () => {
    expect(referenceLine("navetteurs", WITH_MOBPRO)).toBe("EPCI 6,3");
    expect(referenceLine("passagersHab", WITH_MOBPRO)).toBe("EPCI 20");
  });

  it("valeurs du territoire : par habitant et par actif en voiture, conducteurs compris, moyenne mensuelle", () => {
    const v = territoryValues({ passagers: 4500 }, WITH_MOBPRO, 3);
    expect(v.passagersHab).toBe(30);
    expect(v.navetteurs).toBe(2.1);
    expect(v.partVoiture).toBe(55.2);
  });

  it("sans recensement, sous 200 actifs en voiture ou sans trajets conducteurs, pas de navetteurs", () => {
    expect(territoryValues({ passagers: 4500 }, ENTRIES, 1).navetteurs).toBeUndefined();
    const noTrips = [{ ...WITH_MOBPRO[0], keyfigures: kf(4500, 3000, 1.5, 0, null) }];
    expect(territoryValues({ passagers: 4500 }, noTrips, 1).navetteurs).toBeUndefined();
    const small = [{ ...WITH_MOBPRO[0], mobpro: mobpro(150, 40) }, ...WITH_MOBPRO.slice(1)];
    expect(territoryValues({ passagers: 4500 }, small, 1).navetteurs).toBeUndefined();
    expect(territoryValues({ passagers: 4500 }, [], 1).passagersHab).toBeUndefined();
  });

  it("la part des actifs en voiture complète la définition", () => {
    expect(tileHelp("navetteurs", { partVoiture: 55.2 })).toMatch(/55,2 % des actifs résidents vont travailler en voiture\.$/);
    expect(tileHelp("navetteurs", {})).not.toMatch(/résidents vont/);
    expect(tileHelp("passagers", { partVoiture: 55.2 })).not.toMatch(/55,2/);
  });
});
