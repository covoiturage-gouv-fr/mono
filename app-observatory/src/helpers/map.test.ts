import { describe, expect, test } from "vitest";
import { latLngToCell } from "h3-js";
import { FRANCE_VIEW, hexagonsExtent, mapLocale, initialViewFor } from "./map";

describe("vueInitiale", () => {
  test("cadrée sur la bounding box dès la création de la carte", () => {
    expect(initialViewFor([4.18, 45.21, 5.56, 46.14])).toEqual({
      bounds: [4.18, 45.21, 5.56, 46.14],
      fitBoundsOptions: { padding: 20 },
    });
  });

  test("vue explicite prioritaire", () => {
    const view = { latitude: 45, longitude: 5, zoom: 9 };
    expect(initialViewFor([4.18, 45.21, 5.56, 46.14], view)).toBe(view);
  });

  test("sans bounding box exploitable : la France", () => {
    expect(initialViewFor()).toBe(FRANCE_VIEW);
    expect(initialViewFor([Infinity, Infinity, -Infinity, -Infinity])).toBe(FRANCE_VIEW);
  });
});

describe("empriseHexagones", () => {
  const hex = (lat: number, lng: number, count: number) => ({ hex: latLngToCell(lat, lng, 8), count });

  test("cadre sur le cœur des départs et arrivées, sans les hexagones isolés lointains", () => {
    const rennes = Array.from({ length: 50 }, (_, i) => hex(48.1 + (i % 5) * 0.01, -1.68 + Math.floor(i / 5) * 0.01, 40));
    const brest = hex(48.39, -4.49, 1);
    const [west, south, east, north] = hexagonsExtent([...rennes, brest]) as number[];
    expect(west).toBeGreaterThan(-1.8);
    expect(east).toBeLessThan(-1.5);
    expect(south).toBeGreaterThan(48);
    expect(north).toBeLessThan(48.2);
  });

  test("un seul hexagone : une emprise autour de lui", () => {
    const [west, south, east, north] = hexagonsExtent([hex(48.11, -1.68, 3)]) as number[];
    expect(west).toBeLessThan(-1.68);
    expect(east).toBeGreaterThan(-1.68);
    expect(south).toBeLessThan(48.11);
    expect(north).toBeGreaterThan(48.11);
  });

  test("aucun hexagone : pas d'emprise", () => {
    expect(hexagonsExtent([])).toBeUndefined();
  });
});

describe("mapLocale", () => {
  test("chaque carte porte un nom propre, en français", () => {
    expect(mapLocale("Flux de covoiturage")["Map.Title"]).toBe("Carte : Flux de covoiturage");
  });

  test("contrôles en français", () => {
    const locale = mapLocale("Flux");
    expect(locale["NavigationControl.ZoomIn"]).toBe("Zoomer");
    expect(locale["NavigationControl.ZoomOut"]).toBe("Dézoomer");
    expect(locale["FullscreenControl.Enter"]).toBe("Afficher la carte en plein écran");
    expect(locale["FullscreenControl.Exit"]).toBe("Quitter le plein écran");
  });

  test("sans titre : un nom générique", () => {
    expect(mapLocale()["Map.Title"]).toBe("Carte");
  });
});
