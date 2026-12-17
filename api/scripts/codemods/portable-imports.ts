/**
 * Rend les specifiers d'import de `api/` portables entre Deno (import map de deno.jsonc)
 * et Node (package.json `imports` + node_modules) :
 *   - `dep:<alias>`  -> nom réel du package (ou `node:` direct)
 *   - `@/...`        -> `#/...`
 *
 * Idempotent, node: uniquement (fonctionne avec `deno run -A` et `node`).
 * Usage : node scripts/codemods/portable-imports.ts [--check] [--root=<dir>]
 *   --check : n'écrit rien, sort en erreur s'il reste des imports à convertir.
 */
import { readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { dirname, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import process from "node:process";

// Alias de test : gardés tels quels jusqu'au remplacement des libs de test ; la liste se vide après #4040.
const KEEP = new Set(["assert", "expect", "testing-bdd", "testing-mock"]);

// alias `dep:` -> specifier portable (clé de l'import map Deno / nom du package Node).
// Les alias déjà migrés par les PR amont (reflect-metadata, inversify, collections, crypto, encoding, log, s3-lite-client, postgres, path, bcrypt-worker) restent tant que la base est `next` ; une entrée absente du code est sans effet.
const ALIASES: Record<string, string> = {
  "reflect-metadata": "reflect-metadata",
  "inversify": "inversify",
  "http": "node:http",
  "buffer": "node:buffer",
  "url": "node:url",
  "zlib": "node:zlib",
  "fs": "node:fs",
  "fs-promises": "node:fs/promises",
  "superstruct": "superstruct",
  "yaml": "yaml",
  "faker": "@faker-js/faker",
  "commander": "commander",
  "csv-parse": "csv-parse",
  "redis": "ioredis",
  "pg": "pg",
  "express": "express",
  "excel": "exceljs",
  "ajverrors": "ajv-errors",
  "ajvformats": "ajv-formats",
  "ajvkeywords": "ajv-keywords",
  "ajv": "ajv",
  "date-fns-tz": "date-fns-tz",
  "date-fns": "date-fns",
  "date-fns-locale": "date-fns/locale",
  "turf-boolean-point-in-polygon": "@turf/boolean-point-in-polygon",
  "turf-distance": "@turf/distance",
  "turf-helpers": "@turf/helpers",
  "sentry": "@sentry/node",
  "express-rate-limit": "express-rate-limit",
  "handlebars": "handlebars",
  "ibantools": "ibantools",
  "libphonenumber-js": "libphonenumber-js",
  "xss": "xss",
  "body-parser": "body-parser",
  "connect-redis": "connect-redis",
  "express-mung": "express-mung",
  "rate-limit-redis": "rate-limit-redis",
  "express-session": "express-session",
  "cors": "cors",
  "mjml": "mjml",
  "helmet": "helmet",
  "nodemailer": "nodemailer",
  "semver": "semver",
  "collections": "@std/collections",
  "crypto": "@std/crypto",
  "encoding": "@std/encoding",
  "openid-client": "openid-client",
  "log": "@std/log",
  "s3-lite-client": "@bradenmacdonald/s3-lite-client",
  "postgres": "@db/postgres",
  "jose": "jose",
  "path": "@std/path/posix",
  "bcrypt": "bcryptjs",
  "bcrypt-worker": "bcrypt/src/worker.ts",
  "grpc": "@grpc/grpc-js",
  "grpc-proto-loader": "@grpc/proto-loader",
  "sinon": "sinon",
};

// Positions où un specifier peut apparaître : le groupe 3 est le specifier.
const CONTEXTS: RegExp[] = [
  /(\bfrom\s*)(["'])([^"'\n]+)\2/g,
  /(\bimport\s*)(["'])([^"'\n]+)\2/g,
  /(\bimport\s*\(\s*)(["'])([^"'\n]+)\2/g,
  /(\bimport\.meta\.resolve\s*\(\s*)(["'])([^"'\n]+)\2/g,
  /(@ts-types\s*=\s*)(["'])([^"'\n]+)\2/g,
  /(\/\/\/\s*<reference\s+[^>]*?\b(?:types|path)\s*=\s*)(["'])([^"'\n]+)\2/g,
];

const SKIP_DIRS = new Set(["node_modules", ".git", ".cache"]);
const CODEMODS_DIR = "scripts/codemods";
const EXT = /\.(ts|tsx|mts|cts|js|mjs|cjs)$/;

const args = process.argv.slice(2);
const check = args.includes("--check");
const rootArg = args.find((a) => a.startsWith("--root="))?.slice(7);
const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(rootArg ?? join(here, "..", ".."));
const self = fileURLToPath(import.meta.url);

const unknown = new Set<string>();

export function rewriteSpecifier(spec: string): string {
  if (spec.startsWith("@/")) return "#/" + spec.slice(2);
  if (!spec.startsWith("dep:")) return spec;
  const alias = spec.slice(4);
  if (KEEP.has(alias)) return spec;
  const target = ALIASES[alias];
  if (!target) {
    unknown.add(spec);
    return spec;
  }
  return target;
}

export function rewriteSource(src: string): string {
  let out = src;
  for (const re of CONTEXTS) {
    out = out.replace(re, (m, pre: string, q: string, spec: string) => {
      const next = rewriteSpecifier(spec);
      return next === spec ? m : `${pre}${q}${next}${q}`;
    });
  }
  return out;
}

function* walk(dir: string): Generator<string> {
  for (const name of readdirSync(dir)) {
    if (SKIP_DIRS.has(name)) continue;
    const p = join(dir, name);
    if (relative(root, p) === CODEMODS_DIR) continue;
    if (statSync(p).isDirectory()) yield* walk(p);
    else if (EXT.test(name) && p !== self) yield p;
  }
}

if (process.argv[1] && resolve(process.argv[1]) === self) {
  const changed: string[] = [];
  for (const file of walk(root)) {
    const src = readFileSync(file, "utf8");
    const out = rewriteSource(src);
    if (out === src) continue;
    changed.push(relative(root, file));
    if (!check) writeFileSync(file, out);
  }
  console.log(`${check ? "à convertir" : "convertis"} : ${changed.length} fichier(s)`);
  if (unknown.size) {
    console.error(`alias inconnus (à ajouter à ALIASES) : ${[...unknown].join(", ")}`);
    process.exit(1);
  }
  if (check && changed.length) process.exit(1);
}
