import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { lastApiVersion, parseVersions, stableVersions } from "./API_VERSION.ts";

describe("API_VERSION", () => {
  it("parses a comma-separated list, ignoring spaces and empty items", () => {
    assert.deepStrictEqual(parseVersions(" 3.3.0, 3.4.0,,3.5.0 "), ["3.3.0", "3.4.0", "3.5.0"]);
  });

  it("throws on an empty list", () => {
    assertThrows(() => parseVersions(" , "));
  });

  it("keeps lastApiVersion on the stable list", () => {
    assert.deepStrictEqual(lastApiVersion(), stableVersions[stableVersions.length - 1]);
  });
});
