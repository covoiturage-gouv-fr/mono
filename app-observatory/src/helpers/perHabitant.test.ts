import { describe, expect, test } from "vitest";
import { OccupationDataInterface } from "@/interfaces/observatoire/dataInterfaces";
import { passengersPerThousand, perHabitantClass, perHabitantTable, perimeterTilesUrl } from "./perHabitant";

describe("passagers pour 1 000 habitants", () => {
  test("ratio à une décimale, absent sans population", () => {
    expect(passengersPerThousand(6305, 230890)).toBe(27.3);
    expect(passengersPerThousand(10, null)).toBeUndefined();
    expect(passengersPerThousand(10, 0)).toBeUndefined();
  });

  test("classe de la légende : borne basse incluse", () => {
    expect(perHabitantClass(0)?.label).toBe("moins de 5");
    expect(perHabitantClass(5)?.label).toBe("5 à 15");
    expect(perHabitantClass(79.9)?.label).toBe("40 à 80");
    expect(perHabitantClass(3405)?.label).toBe("80 et plus");
    expect(perHabitantClass(undefined)).toBeUndefined();
  });

  test("tuiles des territoires de la maille", () => {
    expect(perimeterTilesUrl("epci")).toMatch(/\/perimeters\/\{z\}\/\{x\}\/\{y\}\.mvt\?type=epci$/);
  });

  test("classement par passagers pour 1 000 habitants, sans population en dernier", () => {
    const rows = [
      { code: "1", libelle: "Cesson", journeys: 50, occupation_rate: 2.2, pop: 18000 },
      { code: "2", libelle: "Rennes", journeys: 6305, occupation_rate: 2.2, pop: 230890 },
      { code: "3", libelle: "Jersey", journeys: 900, occupation_rate: 2, pop: null },
    ] as OccupationDataInterface[];
    expect(perHabitantTable(rows)).toEqual({
      headers: ["Territoire", "Passagers pour 1 000 habitants", "Passagers", "Population"],
      rows: [
        ["Rennes", "27,3", 6305, 230890],
        ["Cesson", "2,8", 50, 18000],
        ["Jersey", "—", 900, "—"],
      ],
    });
  });
});
