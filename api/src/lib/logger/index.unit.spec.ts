import assert from "node:assert/strict";
import { describe, it } from "node:test";
import * as log from "dep:log";
import { setupLogger } from "./index.ts";

describe("setupLogger", () => {
  // Le logger par défaut de std/log reste en INFO si seul le handler est réglé.
  it("règle aussi le niveau du logger par défaut", () => {
    setupLogger("DEBUG");
    assert.deepStrictEqual(log.getLogger().levelName, "DEBUG");
  });

  it("filtre le debug au niveau INFO", () => {
    setupLogger("INFO");
    assert.deepStrictEqual(log.getLogger().levelName, "INFO");
  });
});
