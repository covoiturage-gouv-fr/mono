import { assertEquals, assertThrows } from "dep:assert";
import { afterEach, beforeEach, describe, it } from "dep:testing-bdd";
import { type LevelName, logger, setupLogger } from "./index.ts";

describe("setupLogger", () => {
  const lines: string[] = [];
  const original = console.log;
  beforeEach(() => {
    lines.length = 0;
    console.log = (...a: unknown[]) => void lines.push(a.join(" "));
  });
  afterEach(() => {
    console.log = original;
  });

  it("règle le niveau : DEBUG laisse passer le debug", () => {
    setupLogger("DEBUG");
    logger.debug("d");
    assertEquals(lines.length, 1);
  });

  it("filtre le debug au niveau INFO", () => {
    setupLogger("INFO");
    logger.debug("d");
    assertEquals(lines.length, 0);
  });

  it("refuse un niveau inconnu", () => {
    assertThrows(() => setupLogger("WARNING" as LevelName), Error, "no log level found");
    assertThrows(() => setupLogger("toString" as LevelName), Error, "no log level found");
  });
});
