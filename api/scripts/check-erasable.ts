/**
 * Checks that every .ts file under src and e2e survives Node native type stripping
 * (parameter properties, enums, value namespaces... throw ERR_UNSUPPORTED_TYPESCRIPT_SYNTAX).
 *
 * Needs Node >= 26, from api/:  node scripts/check-erasable.ts [paths...]
 */
import { readdirSync, readFileSync, statSync } from "node:fs";
import { stripTypeScriptTypes } from "node:module";
import { dirname, join, relative, resolve } from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";

const apiDir = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const roots = (process.argv.slice(2).length ? process.argv.slice(2) : ["src", "e2e"]).map((p) => resolve(apiDir, p));

const files: string[] = [];
for (const root of roots) {
  if (statSync(root).isFile()) files.push(root);
  else {
    for (const entry of readdirSync(root, { recursive: true, withFileTypes: true })) {
      if (entry.isFile() && entry.name.endsWith(".ts")) files.push(join(entry.parentPath, entry.name));
    }
  }
}

const failures: string[] = [];
for (const file of files.sort()) {
  try {
    stripTypeScriptTypes(readFileSync(file, "utf8"));
  } catch (e) {
    const err = e as { code?: string; message?: string };
    failures.push(`${relative(apiDir, file)}: ${err.code ?? "error"} ${(err.message ?? "").split("\n")[0]}`);
  }
}

for (const f of failures) console.log(f);
console.log(`${files.length} file(s) checked, ${failures.length} not erasable`);
process.exit(failures.length ? 1 : 0);
