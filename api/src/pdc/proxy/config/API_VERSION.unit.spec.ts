import { assertEquals, assertThrows } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { lastApiVersion, parseVersions, stableVersions } from "./API_VERSION.ts";

describe("API_VERSION", () => {
  it("parses a comma-separated list, ignoring spaces and empty items", () => {
    assertEquals(parseVersions(" 3.3.0, 3.4.0,,3.5.0 "), ["3.3.0", "3.4.0", "3.5.0"]);
  });

  it("throws on an empty list", () => {
    assertThrows(() => parseVersions(" , "));
  });

  it("keeps lastApiVersion on the stable list", () => {
    assertEquals(lastApiVersion(), stableVersions[stableVersions.length - 1]);
  });
});
