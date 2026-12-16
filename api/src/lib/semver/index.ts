// @ts-types="npm:@types/semver@7.8.0"
import { Range, SemVer } from "dep:semver";

export type Version = SemVer;
export type VersionRange = Range;

export function parse(version: string): Version {
  try {
    return new SemVer(version);
  } catch {
    throw new TypeError(`Cannot parse version: ${version}`);
  }
}

export function tryParseRange(range: string): VersionRange | undefined {
  try {
    return new Range(range);
  } catch {
    return undefined;
  }
}

// Rendu historique : "*" pour la plage vide, bornes hautes sans le suffixe -0 de node-semver.
export function formatRange(range: VersionRange): string {
  return range.range.replace(/(<\d+\.\d+\.\d+)-0\b/g, "$1") || "*";
}

export function satisfies(version: Version, range: VersionRange): boolean {
  return range.test(version);
}

export function compare(a: Version, b: Version): number {
  return a.compare(b);
}

// Bornes basses (=, >=, >) de chaque alternative de la plage, sans pré-version ; "*" n'en a pas.
export function lowerBounds(range: VersionRange): Version[][] {
  return range.set.map((comparators) =>
    comparators
      .filter((c) => c.value !== "" && c.operator !== "<" && c.operator !== "<=")
      .map((c) => parse(`${c.semver.major}.${c.semver.minor}.${c.semver.patch}`))
  );
}
