import { describe, expect, test } from "vitest";
import { EDGE_CLASSES, edgeClass, edgeTilesUrl } from "./edgeFlows";

describe("carte des flux par tronçon", () => {
  test("5 classes affichées : flow_class 1 et 2 regroupées", () => {
    expect(EDGE_CLASSES.map((c) => c.min)).toEqual([10, 100, 300, 1000, 3000]);
    expect(edgeClass(1)).toBe(edgeClass(2));
    expect(edgeClass(2).label).toBe("10 à 99");
    expect(edgeClass(3).label).toBe("100 à 299");
    expect(edgeClass(6).label).toBe("3 000 et plus");
    expect(edgeClass(99)).toBe(EDGE_CLASSES[0]);
  });

  test("trait lisible dès la première classe, toujours plus épais", () => {
    const widths = EDGE_CLASSES.map((c) => c.width);
    expect(widths[0]).toBeGreaterThanOrEqual(1.5);
    widths.slice(1).forEach((w, i) => expect(w).toBeGreaterThan(widths[i]));
  });

  test("couleurs de la palette DSFR, à 3:1 au moins sur le liseré blanc (RGAA 3.3)", () => {
    const dsfr = ["#ce614a", "#e1000f", "#a558a0", "#6e445a"];
    const luminance = (rgb: readonly number[]) => {
      const [r, g, b] = rgb.map((v) => {
        const c = v / 255;
        return c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4;
      });
      return 0.2126 * r + 0.7152 * g + 0.0722 * b;
    };
    for (const c of EDGE_CLASSES) {
      expect(dsfr).toContain(c.hex);
      expect(1.05 / (luminance(c.color) + 0.05)).toBeGreaterThanOrEqual(3);
    }
  });

  test("mois et année", () => {
    expect(edgeTilesUrl("month", 2026, 10)).toMatch(/\/edge-flows\/\{z\}\/\{x\}\/\{y\}\.mvt\?year=2026&month=10$/);
    expect(edgeTilesUrl("year", 2025)).toMatch(/\.mvt\?year=2025$/);
  });

  test("pas de carte au trimestre ni au semestre", () => {
    expect(edgeTilesUrl("trimester", 2026)).toBeNull();
    expect(edgeTilesUrl("semester", 2026)).toBeNull();
  });
});
