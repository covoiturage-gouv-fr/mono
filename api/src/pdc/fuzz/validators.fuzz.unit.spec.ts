import "./env.ts";
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { InvalidParamsException } from "#/ilos/common/index.ts";
import {
  fromSchema,
  fuzzRuns,
  fuzzSeed,
  leaksInternals,
  mutate,
  nastyValue,
  prototypeSnapshot,
  Rng,
} from "#/lib/test/fuzz.ts";
import { ValidatorMiddleware as StructValidatorMiddleware } from "#/pdc/providers/superstruct/ValidatorMiddleware.ts";
import { bootValidator, discoverInputs, macro } from "./inputs.ts";

const RUNS = fuzzRuns(150);
// Une validation reste bien en deçà : au-delà, une entrée client bloque la boucle d'événements.
const MAX_MS = 250;

const inputs = await discoverInputs();
const validator = await bootValidator(inputs.bindings);
const prototypes = prototypeSnapshot();

type Outcome = { ok: true } | { ok: false; error: unknown };

// Mesure répétée si elle dépasse le seuil : une pause du GC ne doit pas passer pour un retour arrière.
async function measure(sample: unknown, fn: (s: unknown) => Promise<unknown>): Promise<[Outcome, number]> {
  let best = Infinity;
  let outcome: Outcome = { ok: true };
  for (let attempt = 0; attempt < 3 && best >= MAX_MS; attempt++) {
    const copy = structuredClone(sample);
    const start = performance.now();
    try {
      await fn(copy);
      outcome = { ok: true };
    } catch (error) {
      outcome = { ok: false, error };
    }
    best = Math.min(best, performance.now() - start);
  }
  return [outcome, best];
}

function check(label: string, sample: unknown, ms: number, outcome: Outcome) {
  const repro = () => `${label} : ${JSON.stringify(sample)?.slice(0, 300)}`;
  assert.deepStrictEqual(prototypeSnapshot(), prototypes, `pollution de prototype, ${repro()}`);
  assert.strictEqual(({} as Record<string, unknown>).polluted, undefined, `pollution de prototype, ${repro()}`);
  assert(ms < MAX_MS, `${Math.round(ms)} ms, ${repro()}`);
  if (outcome.ok) return;
  const e = outcome.error as Error;
  assert(e instanceof InvalidParamsException, `${e?.constructor?.name} « ${e?.message} », ${repro()}`);
  const exposed = JSON.stringify({ message: e.message, data: e.rpcError?.data });
  assert(!leaksInternals(exposed), `détail interne exposé ${exposed.slice(0, 300)}, ${repro()}`);
}

describe("fuzz des schémas ajv", () => {
  it("découvre les schémas de toutes les actions", () => {
    assert(inputs.bindings.length >= 30, `${inputs.bindings.length} schémas`);
    assert(inputs.structs.length >= 10, `${inputs.structs.length} structs`);
  });

  for (const [alias, schema] of inputs.bindings) {
    it(alias, async () => {
      const rng = new Rng(fuzzSeed() ^ alias.length * 7919);
      for (let i = 0; i < RUNS; i++) {
        const base = fromSchema(rng, schema, macro);
        const sample = i === 0 ? base : rng.bool(0.1) ? nastyValue(rng) : mutate(rng, base);
        const [outcome, ms] = await measure(sample, (s) => validator.validate(s, alias));
        check(alias, sample, ms, outcome);
      }
    });
  }
});

describe("fuzz des structs superstruct", () => {
  const middleware = new StructValidatorMiddleware();
  const next = (params: unknown) => Promise.resolve(params);

  for (const { action, struct } of inputs.structs) {
    it(action, async () => {
      const rng = new Rng(fuzzSeed() ^ action.length * 104729);
      const keys = Object.keys((struct.schema ?? {}) as object);
      for (let i = 0; i < RUNS; i++) {
        // Les paramètres de requête arrivent en chaînes : on mélange chaînes numériques et valeurs hostiles.
        const base: Record<string, unknown> = {};
        for (const k of keys) {
          if (rng.bool(0.6)) {
            base[k] = rng.pick([String(rng.int(-5, 3000)), "2024-06-01", "true", "a,b", nastyValue(rng)]);
          }
        }
        const sample = rng.bool(0.3) ? mutate(rng, base) : base;
        const [outcome, ms] = await measure(
          sample,
          (s) => middleware.process(s as never, {} as never, next as never, struct),
        );
        check(action, sample, ms, outcome);
      }
    });
  }
});
