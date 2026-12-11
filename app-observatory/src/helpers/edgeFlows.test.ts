import { describe, expect, test } from "vitest";
import { hexToRgb } from "./analysis";
import { EDGE_CLASSES, edgeClass, edgeTilesUrl } from "./edgeFlows";
import { MAP_SEQUENTIAL } from "./palettes";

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

  test("couleurs de la palette des tronçons", () => {
    expect(EDGE_CLASSES.map((c) => c.color)).toEqual(MAP_SEQUENTIAL.map(hexToRgb));
  });

  test("mois et année", () => {
    expect(edgeTilesUrl("month", 2026, 10)).toMatch(/\/edge-flows\/\{z\}\/\{x\}\/\{y\}\.mvt\?year=2026&month=10$/);
    expect(edgeTilesUrl("year", 2025)).toMatch(/\.mvt\?year=2025$/);
  });

  test("trimestre et semestre : année entière", () => {
    expect(edgeTilesUrl("trimester", 2026)).toMatch(/\.mvt\?year=2026$/);
    expect(edgeTilesUrl("semester", 2026)).toMatch(/\.mvt\?year=2026$/);
  });
});
