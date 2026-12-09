import { describe, expect, test } from "vitest";
import { EDGE_CLASSES, edgeClass, edgeTilesUrl } from "./edgeFlows";

describe("carte des flux par tronçon", () => {
  test("une classe par flow_class, de plus en plus épaisse", () => {
    expect(EDGE_CLASSES.map((c) => c.min)).toEqual([10, 30, 100, 300, 1000, 3000]);
    expect(edgeClass(6).label).toBe("3 000 et plus");
    expect(edgeClass(99)).toBe(EDGE_CLASSES[0]);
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
