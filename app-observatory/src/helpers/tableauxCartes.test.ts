import { describe, expect, test } from "vitest";
import {
  AiresCovoiturageDataInterface,
  FluxDataInterface,
  OccupationDataInterface,
} from "@/interfaces/observatoire/dataInterfaces";
import { jenks } from "./analyse";
import { tableauAires, tableauDensite, tableauFlux, tableauOccupation } from "./tableauxCartes";

const flux = (ter_1: string, ter_2: string, passengers: number, distance: number): FluxDataInterface => ({
  ter_1,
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
    const lignes = [flux("Liffré", "Rennes", 12, "194.25" as unknown as number), flux("Vitré", "Rennes", 40, 1200.6)];
    expect(tableauFlux(lignes)).toEqual({
      headers: ["Trajet", "Passagers transportés", "Distance parcourue (km)"],
      rows: [
        ["Vitré – Rennes", 40, 1201],
        ["Liffré – Rennes", 12, 194],
      ],
    });
  });
});

describe("tableaux de cartes complets", () => {
  test("toutes les lignes, triées (la pagination se fait à l'affichage)", () => {
    const t = tableauFlux(Array.from({ length: 150 }, (_, i) => flux(`A${i}`, "B", i, 1)));
    expect(t.rows).toHaveLength(150);
    expect(t.rows[0][0]).toBe("A149 – B");
  });
});

describe("tableauOccupation", () => {
  test("territoires par nombre de trajets, taux à deux décimales", () => {
    const lignes = [
      { code: "1", libelle: "Cesson", journeys: 50, occupation_rate: 2.214 },
      { code: "2", libelle: "Rennes", journeys: 900, occupation_rate: 2.2 },
    ] as OccupationDataInterface[];
    expect(tableauOccupation(lignes)).toEqual({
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
    const lignes = [
      { nom_lieu: "Parking Sud", com_lieu: "Vitré", type: "Parking", nbre_pl: 30 },
      { nom_lieu: "Aire de la gare", com_lieu: "Betton", type: "Aire de covoiturage", nbre_pl: 12 },
    ] as AiresCovoiturageDataInterface[];
    expect(tableauAires(lignes)).toEqual({
      headers: ["Aire", "Commune", "Type", "Places"],
      rows: [
        ["Aire de la gare", "Betton", "Aire de covoiturage", 12],
        ["Parking Sud", "Vitré", "Parking", 30],
      ],
    });
  });

  test("nom ou commune absents dans l'API : ligne gardée, triée en dernier", () => {
    const lignes = [
      { nom_lieu: null, com_lieu: null, type: "Parking", nbre_pl: 5 },
      { nom_lieu: "Aire de la gare", com_lieu: "Betton", type: "Aire de covoiturage", nbre_pl: 12 },
    ] as unknown as AiresCovoiturageDataInterface[];
    expect(tableauAires(lignes).rows).toEqual([
      ["Aire de la gare", "Betton", "Aire de covoiturage", 12],
      ["Sans nom", "Non renseignée", "Parking", 5],
    ]);
  });
});

describe("tableauDensite", () => {
  const mailles = [1, 2, 3, 10, 12, 40].map((count, i) => ({ hex: `h${i}`, count }));
  const analyse = jenks(mailles, "count", ["#a", "#b", "#c"], [1, 1, 1]);

  test("une ligne par classe de la légende : nombre de mailles et part des départs et arrivées", () => {
    expect(tableauDensite(mailles, analyse)).toEqual({
      headers: ["Départs et arrivées par maille", "Nombre de mailles", "Part des départs et arrivées"],
      rows: [
        ["1 – 3", 3, "9 %"],
        ["10 – 12", 2, "32 %"],
        ["40", 1, "59 %"],
      ],
    });
  });

  test("sans données : tableau vide", () => {
    expect(tableauDensite([], []).rows).toEqual([]);
  });
});
