import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import process from "node:process";
import { args } from "./index.ts";

describe("lib/cli", () => {
  it("args() returns the user arguments, without runtime and script path", () => {
    assertEquals(args(), process.argv.slice(2));
  });
});
