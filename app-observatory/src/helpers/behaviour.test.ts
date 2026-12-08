import { describe, expect, test } from "vitest";
import { BehaviourEvolDataInterface, CohortDataInterface } from "@/interfaces/observatoire/dataInterfaces";
import { behaviourEvolution, behaviourUrl, cohortCurves, cohortsUrl, hasCohorts } from "./behaviour";

describe("URLs", () => {
  test("behaviour : année et mois du mois affiché", () => {
    expect(behaviourUrl("38", "dep", "2026-10")).toMatch(/\/observatory\/behaviour\?code=38&type=dep&year=2026&month=10$/);
    expect(behaviourUrl("38", "dep", undefined)).toBeNull();
  });

  test("cohorts : rôle et mois affiché", () => {
    expect(cohortsUrl("38", "dep", "driver", "2026-01")).toMatch(/cohorts\?code=38&type=dep&role=driver&year=2026&month=1$/);
  });

  test("pas de cohortes pour une commune", () => {
    expect(hasCohorts("com")).toBe(false);
    expect(hasCohorts("epci")).toBe(true);
  });
});

const point = (cohort_year: number, cohort_month: number, k: number, retention: string): CohortDataInterface => ({
  cohort_year,
  cohort_month,
  k,
  year: cohort_year,
  month: cohort_month + k,
  cohort_size: 200,
  retained_users: 0,
  retention,
});

describe("cohortCurves", () => {
  test("cohortes arrivées 12, 9, 6 et 3 mois avant, points absents en NaN", () => {
    const rows = [
      point(2025, 10, 1, "0.5000"),
      point(2025, 10, 3, "0.4000"),
      point(2025, 10, 6, "0.3000"),
      point(2025, 10, 12, "0.2000"),
      point(2026, 7, 1, "0.5500"),
      point(2026, 7, 3, "0.4500"),
      point(2026, 8, 1, "0.6000"),
    ];
    const curves = cohortCurves(rows, "2026-10");
    expect(curves.map((c) => c.label)).toEqual(["Arrivés en octobre 2025", "Arrivés en juillet 2026"]);
    expect(curves[0].data).toEqual([50, 40, 30, 20]);
    expect(curves[1].data.slice(0, 2)).toEqual([55, 45]);
    expect(curves[1].data.slice(2).every(Number.isNaN)).toBe(true);
    expect(curves[0].size).toBe(200);
  });

  test("passage d'année : cohorte de décembre vue en mars", () => {
    expect(cohortCurves([point(2025, 12, 3, "0.4")], "2026-03")[0].label).toBe("Arrivés en décembre 2025");
  });
});

describe("behaviourEvolution", () => {
  const row = (year: number, month: number, retention: string | null, regular: number): BehaviourEvolDataInterface => ({
    year,
    month,
    active_users: 100,
    new_users: 0,
    new_territory_users: 0,
    regular_users: regular,
    carpools: 0,
    regular_carpools: 0,
    carpools_median: 1,
    seniority_median_months: 1,
    retention_3m: retention,
  });

  test("du plus ancien au plus récent, arrêtée au mois affiché", () => {
    const evol = behaviourEvolution([row(2026, 11, "0.5", 60), row(2026, 10, "0.3", 50), row(2026, 9, null, 40)], "2026-10");
    expect(evol.labels).toEqual(["Septembre 2026", "Octobre 2026"]);
    expect(evol.retention[0]).toBeNaN();
    expect(evol.retention[1]).toBe(30);
    expect(evol.regularShare).toEqual([40, 50]);
  });
});
