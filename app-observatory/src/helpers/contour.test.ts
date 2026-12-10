import { describe, expect, it } from "vitest";
import { contourUrl } from "./contour";

describe("contourUrl", () => {
  it("demande le contour du territoire", () => {
    expect(contourUrl("200018166", "epci")).toMatch(/\/territory\/contour\?code=200018166&type=epci$/);
  });

  it("pas de contour pour la France : la carte la montre déjà entière", () => {
    expect(contourUrl("XXXXX", "country")).toBeNull();
  });
});
