import { describe, expect, it } from "vitest";
import { CompareEntry, compareUrl, entryValues, positions, referenceLine } from "./compare";

const entry = (over: Partial<CompareEntry> & Pick<CompareEntry, "type" | "label">): CompareEntry => ({
  code: "x",
  libelle: "X",
  pop: 100_000,
  keyfigures: null,
  behaviour: null,
  ...over,
});

const kf = (passengers: number, journeys: number, occupation_rate: number, distance = 0) =>
  ({ passengers, journeys, occupation_rate, distance, duration: 0, intra_journeys: 0, has_incentive: 0 }) as unknown as CompareEntry["keyfigures"];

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
  it("un taux se compare à toutes les références", () => {
    expect(referenceLine("personnesVehicule", ENTRIES)).toBe("EPCI 1,48 · Département 1,44 · France 1,46");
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

describe("positions", () => {
  it("place chaque valeur entre le minimum et le maximum de la ligne", () => {
    expect(positions([10, 20, 15])).toEqual([0, 100, 50]);
  });

  it("valeurs égales ou seule : au milieu ; absente : non placée", () => {
    expect(positions([3, 3])).toEqual([50, 50]);
    expect(positions([3, undefined])).toEqual([50, undefined]);
  });
});
