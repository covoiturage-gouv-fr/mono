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

  // L'image de prod n'embarque ni seeds, ni fausses données : `just migrate` ne doit pas en dépendre au chargement.
  it("migration code does not statically import seeds, fake or synthetic data", () => {
    const dir = join(src, "db");
    const valueImport = /^import\s+(?!type\b)[^;]*?from\s+["'][^"']*\/(?:seeds|fake|synthetic)\//m;
    const offenders = ["cmd-migrate.ts", ...readdirSync(join(dir, "migrator")).map((f) => `migrator/${f}`)]
      .filter((p) => p.endsWith(".ts") && !isTestFile(p))
      .filter((p) => valueImport.test(readFileSync(join(dir, p), "utf8")));
    assert.deepEqual(offenders, []);
  });
});
