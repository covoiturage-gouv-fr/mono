import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

const src = join(fileURLToPath(import.meta.url), "..", "..");
const isTestFile = (path: string) => /\.spec\.ts$/.test(path) || path.includes("/pdc/providers/test/");
const importsDb = /\bfrom\s+["'](?:#\/db\/|(?:\.\.?\/)+db\/)/;

describe("runtime isolation", () => {
  it("API runtime code does not import src/db (migrations, seeds)", () => {
    const offenders = readdirSync(src, { recursive: true, encoding: "utf8" })
      .filter((p) => p.endsWith(".ts") && /^(pdc|ilos|lib)\//.test(p))
      .map((p) => join(src, p))
      .filter((p) => !isTestFile(p))
      .filter((p) => importsDb.test(readFileSync(p, "utf8")));
    assert.deepEqual(offenders, []);
  });
});
