// Regenerate (from api/, R=src/pdc/services/policy/engine/tests/iso): node $R/regen.ts inputs . /tmp/in.json && node $R/regen.ts replay <reference api root> /tmp/in.json $R/campaigns.golden.json
// The reference engine is origin/next under Deno: deno run -A --config <next>/api/deno.jsonc $R/regen.ts replay <next>/api ...
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import {
  decodeCarpool,
  encodeCarpool,
  generate,
  type HandlerSpec,
  type IsoCase,
  type IsoPosition,
} from "./generate.ts";
import { type IsoEngine, type IsoResult, replayCase } from "./replay.ts";

export const ISO_SEED = 20261217;
export const ISO_COUNTS = { stateless: 500, perimeters: 100, stateful: 400, finalize: 400 };

// active campaigns, Europe/Paris; end = first excluded instant
export const ISO_HANDLERS: Array<[string, string, string]> = [
  ["atmb_2ccam_2026", "2026-01-01T00:00:00+01:00", "2027-01-01T00:00:00+01:00"],
  ["ccspsl_2026", "2026-03-01T00:00:00+01:00", "2027-01-01T00:00:00+01:00"],
  ["cotentin_2023", "2023-01-01T00:00:00+01:00", "2027-01-01T00:00:00+01:00"],
  ["covoit_idfm_2026", "2025-12-01T00:00:00+01:00", "2027-07-11T00:00:00+02:00"],
  ["ecov_idfm_2026", "2025-04-28T00:00:00+02:00", "2027-12-22T00:00:00+01:00"],
  ["grand_chatellerault_2026", "2026-01-01T00:00:00+01:00", "2027-01-01T00:00:00+01:00"],
  ["grand_poitiers_2026", "2026-01-01T00:00:00+01:00", "2027-01-01T00:00:00+01:00"],
  ["lannion_tregor_2026", "2025-12-01T00:00:00+01:00", "2027-01-01T00:00:00+01:00"],
  ["la_rochelle_2026", "2026-01-01T00:00:00+01:00", "2027-01-01T00:00:00+01:00"],
  ["nantes_metropole_2024", "2024-01-01T00:00:00+01:00", "2027-01-01T00:00:00+01:00"],
  ["occitanie_2026", "2026-01-01T00:00:00+01:00", "2028-01-01T00:00:00+01:00"],
  ["pmgf_sm4cc_2026", "2026-11-01T00:00:00+01:00", "2027-03-01T00:00:00+01:00"],
  ["rennes_2025", "2025-01-01T00:00:00+01:00", "2027-01-01T00:00:00+01:00"],
];

export interface IsoFixture {
  seed: number;
  operators: string[];
  positions: IsoPosition[];
  cases: Array<Omit<IsoCase, "carpools"> & { carpools: unknown[][]; expected?: IsoResult }>;
}

const ENGINE = "src/pdc/services/policy";

function handlerSpecs(apiRoot: string): HandlerSpec[] {
  const dir = join(apiRoot, ENGINE, "engine/policies");
  const files = readdirSync(dir).filter((f) => f.endsWith(".ts") && !f.endsWith(".spec.ts"));
  const byId = new Map<string, string[]>();
  for (const f of files) {
    const text = readFileSync(join(dir, f), "utf8");
    const id = text.match(/static readonly id = ["']([^"']+)["']/)?.[1];
    if (!id) continue;
    const data = [...text.matchAll(/from "\.\/([^"]+\.data\.ts)"/g)].map((m) => readFileSync(join(dir, m[1]), "utf8"));
    byId.set(id, [text, ...data]);
  }
  return ISO_HANDLERS.map(([id, start, end]) => {
    const sources = byId.get(id);
    if (!sources) throw new Error(`unknown handler ${id}`);
    return { id, start, end, sources };
  });
}

function operators(apiRoot: string): Record<string, string> {
  const text = readFileSync(join(apiRoot, ENGINE, "interfaces/engine/OperatorsEnum.ts"), "utf8");
  return Object.fromEntries([...text.matchAll(/([A-Z0-9_]+)\s*[:=]\s*"([0-9a-f-]{36})"/g)].map((m) => [m[1], m[2]]));
}

export async function loadEngine(apiRoot: string): Promise<IsoEngine> {
  const load = (p: string) => import(pathToFileURL(join(apiRoot, ENGINE, p)).href);
  const [policy, store, repo, ifaces] = await Promise.all([
    load("engine/entities/Policy.ts"),
    load("engine/entities/MetadataStore.ts"),
    load("simulation/InMemoryMetadataRepository.ts"),
    load("interfaces/index.ts"),
  ]);
  return {
    Policy: policy.Policy,
    MetadataStore: store.MetadataStore,
    InMemoryMetadataRepository: repo.InMemoryMetadataRepository,
    MetadataLifetime: ifaces.MetadataLifetime,
  };
}

export function decodeCase(fixture: IsoFixture, c: IsoFixture["cases"][number]): IsoCase {
  const carpools = c.carpools.map((row) => decodeCarpool(row, fixture.operators));
  return { handler: c.handler, mode: c.mode, policy: c.policy, carpools };
}

async function main(args: string[]) {
  const [cmd, apiRoot, input, output] = args;
  if (cmd === "inputs") {
    const { positions, cases } = generate({
      handlers: handlerSpecs(apiRoot),
      operators: operators(apiRoot),
      seed: ISO_SEED,
      counts: ISO_COUNTS,
    });
    const ops = [...new Set(cases.flatMap((c) => c.carpools.map((cp) => cp.operator_uuid)))].sort();
    const fixture: IsoFixture = {
      seed: ISO_SEED,
      operators: ops,
      positions,
      cases: cases.map((c) => ({ ...c, carpools: c.carpools.map((cp) => encodeCarpool(cp, ops)) })),
    };
    writeFileSync(input, JSON.stringify(fixture));
    return;
  }
  if (cmd === "replay") {
    const verbose = args.includes("--verbose");
    const fixture = JSON.parse(readFileSync(input, "utf8")) as IsoFixture;
    const engine = await loadEngine(apiRoot);
    for (const [i, c] of fixture.cases.entries()) {
      c.expected = await replayCase(engine, decodeCase(fixture, c), i, fixture.positions, verbose);
    }
    writeFileSync(output, JSON.stringify(fixture));
    return;
  }
  throw new Error("usage: regen.ts inputs|replay <apiRoot> <inputs.json> [<out.json>] [--verbose]");
}

if (import.meta.main) {
  await main(process.argv.slice(2));
}
