// Fails when an exact pin of package.json differs from the npm: pin of deno.jsonc.
// Node builtins only: node scripts/check-pins.ts (run from api/)
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

type Pins = Record<string, string>;
type Manifest = { dependencies?: Pins; devDependencies?: Pins };

const NPM_SPECIFIER = /^npm:((?:@[^/@]+\/)?[^/@]+)@([^/]+)/;

export function stripJsonComments(src: string): string {
  let out = "";
  let inString = false;
  for (let i = 0; i < src.length; i++) {
    const c = src[i];
    if (inString) {
      out += c;
      if (c === "\\") out += src[++i];
      else if (c === '"') inString = false;
    } else if (c === '"') {
      inString = true;
      out += c;
    } else if (c === "/" && src[i + 1] === "/") {
      while (i < src.length && src[i] !== "\n") i++;
      out += "\n";
    } else if (c === "/" && src[i + 1] === "*") {
      i = src.indexOf("*/", i + 2) + 1;
      if (i === 0) throw new Error("unterminated block comment");
    } else {
      out += c;
    }
  }
  return out;
}

export function comparePins(pkg: Manifest, imports: Pins): string[] {
  const denoVersions = new Map<string, Set<string>>();
  for (const spec of Object.values(imports)) {
    const m = NPM_SPECIFIER.exec(spec);
    if (m) denoVersions.set(m[1], (denoVersions.get(m[1]) ?? new Set()).add(m[2]));
  }

  const errors: string[] = [];
  const check = (name: string, version: string, runtime: boolean) => {
    if (!/^\d+\.\d+\.\d+(-[\w.]+)?$/.test(version)) {
      errors.push(`${name}: package.json pin "${version}" is not exact`);
      return;
    }
    const pins = denoVersions.get(name);
    if (!pins) {
      if (runtime) errors.push(`${name}@${version}: missing from deno.jsonc imports`);
      return;
    }
    if (pins.size !== 1 || !pins.has(version)) {
      errors.push(`${name}: package.json ${version} != deno.jsonc ${[...pins].join(", ")}`);
    }
  };

  for (const [n, v] of Object.entries(pkg.dependencies ?? {})) check(n, v, true);
  for (const [n, v] of Object.entries(pkg.devDependencies ?? {})) check(n, v, false);
  return errors;
}

if (import.meta.main) {
  const read = (f: string) => readFileSync(fileURLToPath(new URL(f, import.meta.url)), "utf8");
  const pkg: Manifest = JSON.parse(read("../package.json"));
  const deno = JSON.parse(stripJsonComments(read("../deno.jsonc")));
  const errors = comparePins(pkg, deno.imports ?? {});
  if (errors.length) {
    console.error(errors.join("\n"));
    process.exit(1);
  }
  console.log("package.json and deno.jsonc pins match");
}
