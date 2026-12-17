import "./env.ts";
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { adversarialStrings, elapsed } from "#/lib/test/fuzz.ts";
import type { Format } from "ajv";
import { bootValidator, discoverInputs, macro } from "./inputs.ts";

// Taille proche de la limite du corps JSON (2 Mo) ; ajv évalue pattern et format même après un maxLength en échec (allErrors).
const LENGTH = 200_000;
// Un motif linéaire traite 200 000 caractères en quelques millisecondes ; au-delà, retour arrière excessif.
const MAX_MS = 100;

const inputs = await discoverInputs();
const validator = await bootValidator(inputs.bindings);

function collectPatterns(node: unknown, out: Set<string>, seen = new Set<unknown>()): Set<string> {
  if (!node || typeof node !== "object" || seen.has(node)) return out;
  seen.add(node);
  const s = node as Record<string, unknown>;
  if (typeof s.pattern === "string") out.add(s.pattern);
  if (typeof s.macro === "string") collectPatterns(macro(s.macro), out, seen);
  for (const v of Object.values(s)) collectPatterns(v, out, seen);
  return out;
}

function assertFast(label: string, fn: (input: string) => unknown, inputs: string[]) {
  for (const input of inputs) {
    const [, ms, error] = elapsed(() => fn(input));
    const sample = JSON.stringify(input.slice(0, 12)) + `… (${input.length})`;
    assert.strictEqual(error, undefined, `${label} lève ${(error as Error)?.message} sur ${sample}`);
    assert(ms < MAX_MS, `${label} : ${Math.round(ms)} ms sur ${sample}`);
  }
}

describe("ReDoS : motifs des schémas ajv", () => {
  const patterns = collectPatterns(inputs.bindings.map(([, s]) => s), new Set());
  it("trouve les motifs", () => assert(patterns.size >= 5, `${patterns.size} motifs`));
  for (const pattern of patterns) {
    it(pattern, () => {
      // ajv compile les motifs avec le drapeau u
      const re = new RegExp(pattern, "u");
      assertFast(pattern, (s) => re.test(s), adversarialStrings(pattern, LENGTH));
    });
  }
});

describe("ReDoS : formats ajv (natifs et maison)", () => {
  const formats = (validator as unknown as { ajv: { formats: Record<string, Format> } }).ajv.formats;
  for (const [name, format] of Object.entries(formats)) {
    it(name, () => {
      const check = typeof format === "function"
        ? format
        : format instanceof RegExp
        ? (s: string) => format.test(s)
        : typeof format === "object" && format && "validate" in format
        ? (s: string) => {
          const v = format.validate as unknown;
          return typeof v === "function" ? v(s) : v instanceof RegExp ? v.test(s) : true;
        }
        : () => true;
      const source = format instanceof RegExp ? format.source : name;
      assertFast(`format ${name}`, check as (s: string) => unknown, adversarialStrings(source, LENGTH));
    });
  }
});

describe("ReDoS : structs superstruct, chaîne adverse dans chaque champ", () => {
  for (const { action, struct } of inputs.structs) {
    it(action, () => {
      const keys = Object.keys((struct.schema ?? {}) as object);
      for (const key of keys) {
        assertFast(
          `${action}.${key}`,
          (s) => struct.validate({ [key]: s }, { coerce: true }),
          adversarialStrings("", LENGTH),
        );
      }
    });
  }
});

describe("validation complète : chaîne de 2 Mo dans chaque champ texte", () => {
  const huge = ["a", "0", "+", "@", "é"].map((c) => c.repeat(2_000_000));
  for (const [alias, schema] of inputs.bindings) {
    it(alias, async () => {
      const props = Object.keys(((schema as { properties?: object }).properties ?? {}) as object);
      for (const key of props) {
        for (const s of huge) {
          const start = performance.now();
          await validator.validate({ [key]: s }, alias).catch(() => undefined);
          const ms = performance.now() - start;
          assert(ms < 5 * MAX_MS, `${alias}.${key} : ${Math.round(ms)} ms sur ${s[0]} × ${s.length}`);
        }
      }
    });
  }
});
