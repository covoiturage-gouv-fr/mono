import { describe, expect, it } from "vitest";
import { contourBounds, contourUrl } from "./contour";

describe("contourUrl", () => {
  it("demande le contour du territoire", () => {
    expect(contourUrl("200018166", "epci")).toMatch(/\/territory\/contour\?code=200018166&type=epci$/);
  });

  it("pas de contour pour la France : la carte la montre déjà entière", () => {
    expect(contourUrl("XXXXX", "country")).toBeNull();
  });
});

describe("contourBounds", () => {
  it("emprise du contour, toutes ses parties comprises", () => {
    const contour = {
      type: "MultiPolygon" as const,
      coordinates: [
        [[[-1.8, 48.0], [-1.5, 48.2], [-1.6, 48.1], [-1.8, 48.0]]],
        [[[-1.4, 47.9], [-1.3, 48.0], [-1.35, 47.95], [-1.4, 47.9]]],
      ],
    };
    expect(contourBounds(contour, [0, 0, 1, 1])).toEqual([-1.8, 47.9, -1.3, 48.2]);
  });

  it("sans contour : emprise de repli", () => {
    expect(contourBounds(null, [0, 0, 1, 1])).toEqual([0, 0, 1, 1]);
    expect(contourBounds(undefined, undefined)).toBeUndefined();
  });
});
