import { describe, expect, test } from "vitest";
import { OccupationDataInterface } from "@/interfaces/observatoire/dataInterfaces";
import {
  commuterClass,
  commuterClasses,
  commutersOf,
  commutersTable,
  passengersPerThousand,
  perHabitantClass,
  perHabitantTable,
  perimeterTilesUrl,
} from "./perHabitant";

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

describe("équivalent navetteurs pour 1 000 actifs en voiture", () => {
  const row = (over: Partial<OccupationDataInterface>) =>
    ({ code: "1", libelle: "Rennes", journeys: 3000, trips: 1800, occupation_rate: 2.2, pop: 230890, car_workers: 40000, ...over }) as OccupationDataInterface;

  test("passagers et conducteurs, moyenne mensuelle de la période", () => {
    expect(commutersOf(row({}), 1)).toBe(3);
    expect(commutersOf(row({ journeys: 9000, trips: 5400 }), 3)).toBe(3);
  });

  test("absent sans trajets conducteurs, sans recensement ou sous 200 actifs en voiture", () => {
    expect(commutersOf(row({ trips: undefined }), 1)).toBeUndefined();
    expect(commutersOf(row({ car_workers: null }), 1)).toBeUndefined();
    expect(commutersOf(row({ car_workers: 150 }), 1)).toBeUndefined();
  });

  test("effectif pondéré renvoyé en chaîne", () => {
    expect(commutersOf(row({ car_workers: "40000.4" as unknown as number }), 1)).toBe(3);
  });

  test("classes de Jenks sur les territoires connus, borne basse incluse", () => {
    const classes = commuterClasses([0.2, 0.4, undefined, 3.1, 3.3, 12, 12.4, 30, 31, 80, 82.5]);
    expect(classes.map((c) => c.label)).toEqual(["0,2 à 0,4", "3,1 à 3,3", "12 à 12,4", "30 à 31", "80 à 82,5"]);
    expect(commuterClass(3.2, classes)?.label).toBe("3,1 à 3,3");
    expect(commuterClass(90, classes)?.label).toBe("80 à 82,5");
    expect(commuterClass(undefined, classes)).toBeUndefined();
    expect(commuterClasses([undefined])).toEqual([]);
  });

  test("classement par équivalent navetteurs, hors recensement en dernier", () => {
    const rows = [
      row({ code: "1", libelle: "Cesson", journeys: 100, trips: 60, car_workers: 4000 }),
      row({ code: "2", libelle: "Rennes" }),
      row({ code: "3", libelle: "Jersey", car_workers: null }),
    ];
    expect(commutersTable(rows, 1)).toEqual({
      headers: ["Territoire", "Équivalent navetteurs pour 1 000 actifs en voiture", "Trajets covoiturés", "Actifs en voiture (INSEE)"],
      rows: [
        ["Rennes", "3", 4800, 40000],
        ["Cesson", "1", 160, 4000],
        ["Jersey", "—", 4800, "—"],
      ],
    });
  });
});
