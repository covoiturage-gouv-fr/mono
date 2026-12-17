// Source de vérité de la version de Node = docker/api-node/Dockerfile (bumpé par Dependabot).
// Node builtins only: node scripts/node-version.ts [--check] (run from api/)
//   sans option : affiche la version ; --check : vérifie aussi engines.node de package.json.
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const FROM_NODE = /^FROM\s+node:(\d+\.\d+\.\d+)-slim(?:@sha256:[0-9a-f]{64})?(?:\s|$)/gm;
const ENGINES = /^>=(\d+)\.(\d+)\.(\d+)\s+<(\d+)$/;

export function dockerfileNodeVersion(src: string): string {
  const versions = [...new Set([...src.matchAll(FROM_NODE)].map((m) => m[1]))];
  if (versions.length === 0) throw new Error("no 'FROM node:<x.y.z>-slim' stage found");
  if (versions.length > 1) throw new Error(`node stages differ: ${versions.join(" vs ")}`);
  return versions[0];
}

const parts = (v: string) => v.split(".").map(Number);

export function checkEngines(range: string, version: string): string[] {
  const m = ENGINES.exec(range.trim());
  if (!m) return [`engines.node '${range}' must look like '>=X.Y.Z <X+1'`];
  const [major, minor, patch] = [Number(m[1]), Number(m[2]), Number(m[3])];
  const [vMajor, vMinor, vPatch] = parts(version);
  const errors: string[] = [];
  if (Number(m[4]) !== major + 1) errors.push(`engines.node '${range}': upper bound must be <${major + 1}`);
  if (vMajor !== major) errors.push(`Dockerfile node ${version} has another major than engines.node '${range}'`);
  else if (vMinor < minor || (vMinor === minor && vPatch < patch)) {
    errors.push(`engines.node lower bound ${major}.${minor}.${patch} is above Dockerfile node ${version}`);
  }
  return errors;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const read = (rel: string) => readFileSync(new URL(rel, import.meta.url), "utf8");
  try {
    const version = dockerfileNodeVersion(read("../../docker/api-node/Dockerfile"));
    if (process.argv.includes("--check")) {
      const errors = checkEngines(JSON.parse(read("../package.json")).engines?.node ?? "", version);
      if (errors.length) throw new Error(errors.join("\n"));
    }
    console.log(version);
  } catch (e) {
    console.error(`node-version: ${(e as Error).message}`);
    process.exit(1);
  }
}
