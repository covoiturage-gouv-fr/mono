import { describe, expect, it } from "vitest";
import { carpoolerTrips, commutersPer1000CarWorkers, monthsOfPeriod } from "./mobpro";

describe("carpoolerTrips", () => {
  it("trajets passagers et conducteurs, sans trajets conducteurs connus rien", () => {
    expect(carpoolerTrips(1200, "800")).toBe(2000);
    expect(carpoolerTrips(1200, undefined)).toBeUndefined();
    expect(carpoolerTrips(null, 800)).toBeUndefined();
  });
});

describe("commutersPer1000CarWorkers", () => {
  it("40 trajets par mois font un navetteur, pour 1 000 actifs en voiture", () => {
    expect(commutersPer1000CarWorkers(1364, 3410, 1)).toBe(10);
    expect(commutersPer1000CarWorkers(3 * 1364, 3410, 3)).toBe(10);
  });

  it("masqué sous 200 actifs, sans recensement ou sans trajets connus", () => {
    expect(commutersPer1000CarWorkers(40, 199, 1)).toBeUndefined();
    expect(commutersPer1000CarWorkers(40, 200, 1)).toBe(5);
    expect(commutersPer1000CarWorkers(40, null, 1)).toBeUndefined();
    expect(commutersPer1000CarWorkers(undefined, 1000, 1)).toBeUndefined();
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
