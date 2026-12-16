import { assertEquals, assertNotEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { hostname } from "node:os";
import { getHostName } from "./index.ts";

describe("lib/net getHostName", () => {
  it("returns the machine hostname", () => {
    assertNotEquals(getHostName(), "");
    assertEquals(getHostName(), hostname());
  });
});
