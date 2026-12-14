import { describe, expect, it } from "vitest";
import { CompareEntry, compareUrl, entryValues, profileTable, referenceLine } from "./compare";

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

describe("profileTable", () => {
  it("territoire, maille supérieure, France et écart avec la plus proche", () => {
    const t = profileTable(ENTRIES)!;
    expect(t.headers).toEqual(["Indicateur", "Grenoble", "EPCI (X)", "France (X)", "Écart"]);
    const row = (label: string) => t.rows.find((r) => r[0] === label);
    expect(row("Personnes par véhicule")).toEqual(["Personnes par véhicule", "1,5", "1,48", "1,46", "=" ]);
    expect(row("Passagers pour 1 000 habitants")).toEqual(["Passagers pour 1 000 habitants", "30", "20", "15", "+50 %"]);
  });

  it("distance face à la France seule", () => {
    const row = profileTable(ENTRIES)!.rows.find((r) => r[0] === "Distance moyenne");
    expect(row?.[2]).toBe("—");
    expect(row?.[4]).toMatch(/km$/);
  });

  it("sans réponse, pas de tableau", () => {
    expect(profileTable([])).toBeUndefined();
  });

  const WITH_MOBPRO = ENTRIES.map((e, i) => ({ ...e, mobpro: [mobpro(30_000, 55.2), mobpro(60_000, 60.1), mobpro(250_000, 70), mobpro(15_000_000, 70.3)][i] }));

  it("passagers par mois pour 100 actifs en voiture et part des actifs en voiture (INSEE)", () => {
    const t = profileTable(WITH_MOBPRO, 3)!;
    const row = (label: string) => t.rows.find((r) => r[0] === label);
    expect(row("Passagers par mois pour 100 actifs en voiture")?.slice(1, 4)).toEqual(["5", "5", "2,3"]);
    expect(row("Actifs allant travailler en voiture")?.slice(1, 4)).toEqual(["55,2 %", "60,1 %", "70,3 %"]);
  });

  it("pas d'indice INSEE sans recensement ou sous 200 actifs en voiture", () => {
    const labels = (entries: CompareEntry[]) => profileTable(entries)!.rows.map((r) => r[0]);
    expect(labels(ENTRIES)).not.toContain("Passagers par mois pour 100 actifs en voiture");
    const small = [{ ...WITH_MOBPRO[0], mobpro: mobpro(150, 40) }, ...WITH_MOBPRO.slice(1)];
    expect(labels(small)).not.toContain("Passagers par mois pour 100 actifs en voiture");
    expect(labels(small)).toContain("Actifs allant travailler en voiture");
  });
});
