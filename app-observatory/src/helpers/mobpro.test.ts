import { describe, expect, it } from "vitest";
import { highPotential, monthsOfPeriod, per100CarWorkers } from "./mobpro";

describe("per100CarWorkers", () => {
  it("moyenne mensuelle pour 100 actifs en voiture", () => {
    expect(per100CarWorkers(612, 3410, 1)).toBe(17.9);
    expect(per100CarWorkers(3 * 612, 3410, 3)).toBe(17.9);
  });

  it("masqué sous 200 actifs, sans recensement ou sans passagers connus", () => {
    expect(per100CarWorkers(50, 199, 1)).toBeUndefined();
    expect(per100CarWorkers(50, 200, 1)).toBe(25);
    expect(per100CarWorkers(50, null, 1)).toBeUndefined();
    expect(per100CarWorkers(undefined, 1000, 1)).toBeUndefined();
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

describe("highPotential", () => {
  const link = (carWorkers: number | null, index: number | undefined) => ({ carWorkers, index });

  it("plus d'actifs que la médiane et indice dans le quart le plus bas", () => {
    const links = [
      link(5000, 2), // fort potentiel
      link(4000, 30),
      link(3000, 3),
      link(500, 1), // indice bas, mais moins d'actifs que la médiane
      link(600, 20),
      link(400, 25),
      link(300, 40),
      link(250, 35),
    ];
    expect(highPotential(links)).toEqual([true, false, false, false, false, false, false, false]);
  });

  it("jamais sous 200 actifs ni sans indice", () => {
    const links = [link(150, undefined), link(null, undefined), link(5000, 1), link(300, 50)];
    expect(highPotential(links)).toEqual([false, false, true, false]);
  });

  it("aucune liaison éligible", () => {
    expect(highPotential([link(null, undefined)])).toEqual([false]);
  });
});
