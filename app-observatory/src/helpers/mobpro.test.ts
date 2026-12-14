import { describe, expect, it } from "vitest";
import { carpoolersPer1000CarWorkers, monthsOfPeriod } from "./mobpro";

describe("carpoolersPer1000CarWorkers", () => {
  it("40 trajets passagers par mois font un actif, pour 1 000 actifs en voiture", () => {
    expect(carpoolersPer1000CarWorkers(1364, 3410, 1)).toBe(10);
    expect(carpoolersPer1000CarWorkers(3 * 1364, 3410, 3)).toBe(10);
  });

  it("masqué sous 200 actifs, sans recensement ou sans passagers connus", () => {
    expect(carpoolersPer1000CarWorkers(40, 199, 1)).toBeUndefined();
    expect(carpoolersPer1000CarWorkers(40, 200, 1)).toBe(5);
    expect(carpoolersPer1000CarWorkers(40, null, 1)).toBeUndefined();
    expect(carpoolersPer1000CarWorkers(undefined, 1000, 1)).toBeUndefined();
  });
});

describe("monthsOfPeriod", () => {
  it("mois d'une période complète", () => {
    expect(monthsOfPeriod("month")).toBe(1);
    expect(monthsOfPeriod("trimester")).toBe(3);
    expect(monthsOfPeriod("semester")).toBe(6);
    expect(monthsOfPeriod("year")).toBe(12);
  });
});
