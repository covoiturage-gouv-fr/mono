import { compare, lowerBounds, parse, tryParseRange } from "@/lib/semver/index.ts";

// Vrai si la plage ne couvre aucune version inférieure à `minimum` : /v3, /v3.4, "*" et "" restent exclus.
export function isAtLeast(apiVersionRange: string | undefined, minimum: string): boolean {
  const range = tryParseRange(apiVersionRange ?? "");
  if (!range) return false;
  const floor = parse(minimum);
  return lowerBounds(range).every((lowers) => {
    if (!lowers.length) return false;
    const lower = lowers.reduce((a, b) => (compare(a, b) >= 0 ? a : b));
    return compare(lower, floor) >= 0;
  });
}
