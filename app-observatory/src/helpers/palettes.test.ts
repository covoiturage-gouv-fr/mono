import { describe, expect, test } from "vitest";
import { hexToRgb } from "./analysis";
import { MAP_CATEGORICAL, MAP_OTHER, MAP_SEQUENTIAL } from "./palettes";

const luminance = (hex: string) => {
  const [r, g, b] = hexToRgb(hex).map((v) => {
    const c = v / 255;
    return c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4;
  });
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
};

describe("palettes des cartes", () => {
  test("séquentielle : 5 classes de plus en plus foncées, lisibles sans distinguer les teintes", () => {
    expect(MAP_SEQUENTIAL).toHaveLength(5);
    const l = MAP_SEQUENTIAL.map(luminance);
    l.slice(1).forEach((v, i) => expect(v).toBeLessThan(l[i]));
  });

  test("catégorielle : couleurs distinctes, sans celle de « autres »", () => {
    expect(new Set(MAP_CATEGORICAL).size).toBe(MAP_CATEGORICAL.length);
    expect(MAP_CATEGORICAL).not.toContain(MAP_OTHER);
  });
});
