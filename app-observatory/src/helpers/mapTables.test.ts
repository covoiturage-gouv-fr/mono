import { describe, expect, test } from "vitest";
import {
  AiresCovoiturageDataInterface,
  FluxDataInterface,
  OccupationDataInterface,
} from "@/interfaces/observatoire/dataInterfaces";
import { jenks } from "./analysis";
import { parkingAreasTable, densityTable, flowsTable, linksTable, occupationTable } from "./mapTables";

const flux = (
  ter_1: string,
  ter_2: string,
  passengers: number,
  distance: number,
  car_workers: number | null = null,
): FluxDataInterface => ({
  ter_1,
  car_workers,
  ter_2,
  passengers,
  distance,
  duration: 0,
  lng_1: 0,
  lat_1: 0,
  lng_2: 0,
  lat_2: 0,
});

describe("tableauFlux", () => {
  test("les flux de la carte, du plus fréquenté au moins fréquenté", () => {
    // L'API renvoie la distance en chaîne.
    const rows = [flux("Liffré", "Rennes", 12, "194.25" as unknown as number), flux("Vitré", "Rennes", 40, 1200.6)];
    expect(flowsTable(rows)).toEqual({
      headers: ["Trajet", "Passagers transportés", "Distance parcourue (km)"],
      rows: [
        ["Vitré – Rennes", 40, 1201],
        ["Liffré – Rennes", 12, 194],
      ],
    });
  });
});

describe("tableau des liaisons", () => {
  test("les plus fréquentées d'abord, part du total et distance moyenne", () => {
    const rows = [
      flux("Liffré", "Rennes", 10, 200),
      flux("Vitré", "Rennes", 30, "1200" as unknown as number),
      flux("Bruz", "Rennes", 60, 600),
    ];
    expect(linksTable(rows, 2)).toEqual({
      headers: [
        "Liaison",
        "Passagers transportés",
        "Part des passagers",
        "Distance moyenne (km)",
        "Actifs en voiture (INSEE)",
        "Actifs covoiturés pour 1 000 actifs en voiture",
      ],
      rows: [
        ["Bruz – Rennes", 60, "60,0 %", 10, "—", "—"],
        ["Vitré – Rennes", 30, "30,0 %", 40, "—", "—"],
      ],
    });
  });

  test("aucun passager : pas de division par zéro", () => {
    expect(linksTable([flux("A", "B", 0, 0)], 10).rows).toEqual([["A – B", 0, "—", "—", "—", "—"]]);
  });

  test("actifs en voiture et indice mensuel ; indice masqué sous 200 actifs", () => {
    // L'API renvoie les effectifs pondérés en chaîne.
    const rows = [flux("A", "B", 300, 0, "1499.6" as unknown as number), flux("C", "D", 90, 0, 150)];
    const t = linksTable(rows, 10, { months: 3 });
    expect(t.rows.map((r) => r.slice(4))).toEqual([
      [1500, "1,7"],
      [150, "—"],
    ]);
  });

  test("tri par potentiel : fort potentiel d'abord, puis par actifs en voiture", () => {
    const rows = [
      flux("Gros", "Couvert", 900, 0, 1000),
      flux("Petit", "X", 50, 0, 250),
      flux("Fort", "Potentiel", 20, 0, 5000),
      flux("Moyen", "Y", 300, 0, 3000),
      flux("Sans", "Insee", 400, 0, null),
    ];
    const t = linksTable(rows, 10, { months: 1, sort: "potential" });
    expect(t.rows.map((r) => r[0])).toEqual([
      "Fort – Potentiel",
      "Moyen – Y",
      "Gros – Couvert",
      "Petit – X",
      "Sans – Insee",
    ]);
    expect(t.rows[0][5]).toEqual({ value: "0,1", badge: "fort potentiel" });
  });
});

describe("tableaux de cartes complets", () => {
  test("toutes les lignes, triées (la pagination se fait à l'affichage)", () => {
    const t = flowsTable(Array.from({ length: 150 }, (_, i) => flux(`A${i}`, "B", i, 1)));
    expect(t.rows).toHaveLength(150);
    expect(t.rows[0][0]).toBe("A149 – B");
  });
});

describe("tableauOccupation", () => {
  test("territoires par nombre de trajets, taux à deux décimales", () => {
    const rows = [
      { code: "1", libelle: "Cesson", journeys: 50, occupation_rate: 2.214 },
      { code: "2", libelle: "Rennes", journeys: 900, occupation_rate: 2.2 },
    ] as OccupationDataInterface[];
    expect(occupationTable(rows)).toEqual({
      headers: ["Territoire", "Véhicules partagés", "Taux d’occupation"],
      rows: [
        ["Rennes", 900, "2,2"],
        ["Cesson", 50, "2,21"],
      ],
    });
  });
});

describe("tableauAires", () => {
  test("une ligne par aire, triée par commune puis par nom", () => {
    const rows = [
      { nom_lieu: "Parking Sud", com_lieu: "Vitré", type: "Parking", nbre_pl: 30 },
      { nom_lieu: "Aire de la gare", com_lieu: "Betton", type: "Aire de covoiturage", nbre_pl: 12 },
    ] as AiresCovoiturageDataInterface[];
    expect(parkingAreasTable(rows)).toEqual({
      headers: ["Aire", "Commune", "Type", "Places"],
      rows: [
        ["Aire de la gare", "Betton", "Aire de covoiturage", 12],
        ["Parking Sud", "Vitré", "Parking", 30],
      ],
    });
  });

  test("nom ou commune absents dans l'API : ligne gardée, triée en dernier", () => {
    const rows = [
      { nom_lieu: null, com_lieu: null, type: "Parking", nbre_pl: 5 },
      { nom_lieu: "Aire de la gare", com_lieu: "Betton", type: "Aire de covoiturage", nbre_pl: 12 },
    ] as unknown as AiresCovoiturageDataInterface[];
    expect(parkingAreasTable(rows).rows).toEqual([
      ["Aire de la gare", "Betton", "Aire de covoiturage", 12],
      ["Sans nom", "Non renseignée", "Parking", 5],
    ]);
  });
});

describe("tableauDensite", () => {
  const cells = [1, 2, 3, 10, 12, 40].map((count, i) => ({ hex: `h${i}`, count }));
  const analysis = jenks(cells, "count", ["#a", "#b", "#c"], [1, 1, 1]);

  test("une ligne par classe de la légende : nombre de mailles et part des départs et arrivées", () => {
    expect(densityTable(cells, analysis)).toEqual({
      headers: ["Départs et arrivées par maille", "Nombre de mailles", "Part des départs et arrivées"],
      rows: [
        ["1 – 3", 3, "9 %"],
        ["10 – 12", 2, "32 %"],
        ["40", 1, "59 %"],
      ],
    });
  });

  test("sans données : tableau vide", () => {
    expect(densityTable([], []).rows).toEqual([]);
  });
});
