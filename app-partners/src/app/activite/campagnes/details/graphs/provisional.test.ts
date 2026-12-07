import { describe, expect, test } from "vitest";
import { isLastMonthCurrent, provisionalSegment } from "./provisional";

const now = new Date(2026, 11, 6);

describe("isLastMonthCurrent", () => {
  test("dernier libellé = mois en cours", () => {
    expect(isLastMonthCurrent(["10/2026", "11/2026", "12/2026"], now)).toBe(true);
  });
  test("campagne terminée", () => {
    expect(isLastMonthCurrent(["10/2026", "11/2026"], now)).toBe(false);
  });
  test("même mois d'une autre année", () => {
    expect(isLastMonthCurrent(["12/2025"], now)).toBe(false);
  });
  test("aucun libellé", () => {
    expect(isLastMonthCurrent([], now)).toBe(false);
  });
});

describe("provisionalSegment", () => {
  test("pointillés sur le dernier segment seulement", () => {
    const dash = provisionalSegment(3, true);
    expect(dash({ p1DataIndex: 2 })).toEqual([6, 6]);
    expect(dash({ p1DataIndex: 1 })).toBeUndefined();
  });
  test("rien si le dernier point n'est pas le mois en cours", () => {
    expect(provisionalSegment(3, false)({ p1DataIndex: 2 })).toBeUndefined();
  });
});
