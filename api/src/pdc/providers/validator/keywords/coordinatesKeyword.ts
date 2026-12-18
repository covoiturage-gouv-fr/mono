import type { KeywordDefinition } from "#/pdc/providers/validator/index.ts";

const BOUNDS: Record<string, number> = { lat: 90, lon: 180 };

export const coordinatesKeyword: KeywordDefinition = {
  keyword: "coordinates",
  type: "number",
  compile(latOrLon: string) {
    const bound = BOUNDS[latOrLon];
    if (bound === undefined) throw new Error("Unsupported coordinate");
    return (data: number): boolean => Number.isFinite(data) && Math.abs(data) <= bound;
  },
  metaSchema: {
    type: "string",
    enum: ["lon", "lat"],
  },
};
