import { describe, expect, it } from "vitest";
import { INCENTIVE_LABELS, incentiveGroups } from "./incentive";

describe("incentiveGroups", () => {
  it("renvoie les groupes de trajets disjoints dans l'ordre des libellés", () => {
    const row = {
      carpools: "100",
      carpools_collectivite_only: "50",
      carpools_collectivite_operator: "10",
      carpools_operator_only: 5,
      carpools_other: 15,
      no_incentive: 20,
      // lignes d'incitation : un trajet à deux financeurs y compte deux fois
      collectivite: 60,
      operateur: 15,
      autres: 15,
    };
    const values = incentiveGroups(row);
    expect(values).toEqual([50, 10, 5, 15, 20]);
    expect(values).toHaveLength(INCENTIVE_LABELS.length);
    expect(values.reduce((a, v) => a + v, 0)).toBe(100);
  });

  it("vide sans ligne", () => {
    expect(incentiveGroups(undefined)).toEqual([]);
  });

  it("compte 0 un groupe absent (mois sans compteur)", () => {
    expect(incentiveGroups({ no_incentive: 3 })).toEqual([0, 0, 0, 0, 3]);
  });
});
