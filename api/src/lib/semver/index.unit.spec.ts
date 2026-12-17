import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { compare, formatRange, parse, satisfies, tryParseRange } from "./index.ts";

const VERSIONS = ["3.3.0", "3.4.0", "3.5.0", "3.6.0", "3.5.1", "3.5.0-rc.1"];

// [entrée, plage formatée (null = invalide), satisfaite par VERSIONS (1/0)]
const RANGES: [string, string | null, string][] = [
  ["v3", ">=3.0.0 <4.0.0", "111110"],
  ["v3.3", ">=3.3.0 <3.4.0", "100000"],
  ["v4", ">=4.0.0 <5.0.0", "000000"],
  ["v3.5", ">=3.5.0 <3.6.0", "001010"],
  ["v3.3.0", "3.3.0", "100000"],
  ["3.5.0", "3.5.0", "001000"],
  ["3", ">=3.0.0 <4.0.0", "111110"],
  ["3.x", ">=3.0.0 <4.0.0", "111110"],
  ["v3.x", ">=3.0.0 <4.0.0", "111110"],
  ["*", "*", "111110"],
  ["", "*", "111110"],
  ["latest", null, ""],
  ["v3.5.1", "3.5.1", "000010"],
  ["V3", null, ""],
  ["v03", null, ""],
  ["v3.3.0-rc.1", "3.3.0-rc.1", "000000"],
  ["v3.4abc", null, ""],
  [">=3.5.0 <3.6.0", ">=3.5.0 <3.6.0", "001010"],
  ["^3.3", ">=3.3.0 <4.0.0", "111110"],
  ["~3.3", ">=3.3.0 <3.4.0", "100000"],
  ["v3.3.x", ">=3.3.0 <3.4.0", "100000"],
  ["v3.10", ">=3.10.0 <3.11.0", "000000"],
  ["v 3", null, ""],
  ["v-3", null, ""],
  ["null", null, ""],
  ["1e3", null, ""],
  ["v3.5||v3.4", ">=3.5.0 <3.6.0||>=3.4.0 <3.5.0", "011010"],
  ["v3.5.0 - v3.6.0", ">=3.5.0 <=3.6.0", "001110"],
  ["v3.", null, ""],
  ["v.3", null, ""],
  ["v3..5", null, ""],
];

describe("semver", () => {
  for (const [input, formatted, satisfied] of RANGES) {
    it(`tryParseRange(${JSON.stringify(input)})`, () => {
      const range = tryParseRange(input);
      if (formatted === null) return assert.deepStrictEqual(range, undefined);
      assert.deepStrictEqual(formatRange(range!), formatted);
      assert.deepStrictEqual(VERSIONS.map((v) => satisfies(parse(v), range!) ? 1 : 0).join(""), satisfied);
    });
  }

  it("parse", () => {
    const fields = (v: string) => {
      const { major, minor, patch, prerelease, build } = parse(v);
      return { major, minor, patch, prerelease: [...prerelease], build: [...build] };
    };
    assert.deepStrictEqual(fields("3.5.0"), { major: 3, minor: 5, patch: 0, prerelease: [], build: [] });
    assert.deepStrictEqual(fields("v3.5.0"), { major: 3, minor: 5, patch: 0, prerelease: [], build: [] });
    assert.deepStrictEqual(fields("3.5.0-rc.1+b"), {
      major: 3,
      minor: 5,
      patch: 0,
      prerelease: ["rc", 1],
      build: ["b"],
    });
    for (const v of ["3.5", "abc", "", "3.5.0.1"]) {
      assertThrows(() => parse(v), TypeError, "Cannot parse version");
    }
  });

  it("compare", () => {
    assert.deepStrictEqual(compare(parse("3.5.0"), parse("3.4.9")), 1);
    assert.deepStrictEqual(compare(parse("3.5.0"), parse("3.5.0")), 0);
    assert.deepStrictEqual(compare(parse("3.5.0-rc.1"), parse("3.5.0")), -1);
    assert.deepStrictEqual(compare(parse("3.4.0"), parse("3.5.0")), -1);
  });
});
