import { compare, parse, tryParseRange } from "@/lib/semver/index.ts";

// Vrai si la plage ne couvre aucune version inférieure à `minimum` : /v3, /v3.4, "*" et "" restent exclus.
export function isAtLeast(apiVersionRange: string | undefined, minimum: string): boolean {
  const range = tryParseRange(apiVersionRange ?? "");
  if (!range) return false;
  const floor = parse(minimum);
  return range.every((comparators) => {
    const lowers = comparators
      .filter((c) => Number.isFinite(c.major) && c.operator !== "<" && c.operator !== "<=")
      .map((c) => ({
        major: c.major,
        minor: Number.isFinite(c.minor) ? c.minor : 0,
        patch: Number.isFinite(c.patch) ? c.patch : 0,
        prerelease: [],
        build: [],
      }));
    if (!lowers.length) return false;
    const lower = lowers.reduce((a, b) => (compare(a, b) >= 0 ? a : b));
    return compare(lower, floor) >= 0;
  });
}
