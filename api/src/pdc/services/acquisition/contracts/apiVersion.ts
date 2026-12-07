import { parse, satisfies, tryParseRange } from "dep:semver";

// Une plage large (/v3) reste sur le comportement historique : seul /v3.5 cible le nouveau.
export function isV3_5Only(apiVersionRange?: string): boolean {
  const range = tryParseRange(apiVersionRange ?? "");
  return !!range && satisfies(parse("3.5.0"), range) && !satisfies(parse("3.4.0"), range);
}
