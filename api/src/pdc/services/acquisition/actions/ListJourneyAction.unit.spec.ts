import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { listLimit } from "./ListJourneyAction.ts";

describe("listLimit", () => {
  it("defaults to 50", () => {
    assertEquals(listLimit(undefined), 50);
    assertEquals(listLimit(0), 50);
  });

  it("keeps a limit up to 1000", () => {
    assertEquals(listLimit(1), 1);
    assertEquals(listLimit(1000), 1000);
  });

  it("caps a larger limit at 1000 (v3.4 and earlier)", () => {
    assertEquals(listLimit(1001), 1000);
    assertEquals(listLimit(100_000), 1000);
  });
});
