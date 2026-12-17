// Runtime-agnostic replay: engine classes are injected so the same code drives any engine version.
import { type IsoCarpool, type IsoCase, type IsoPosition, parisOffset } from "./generate.ts";

interface ExportedIncentive {
  _id?: number;
  statelessAmount: number;
  statefulAmount: number;
  status: string;
  state: string;
  [key: string]: unknown;
}
interface IncentiveLike {
  export(): ExportedIncentive;
}
interface PolicyLike {
  processStateless(carpool: unknown, onReject?: (reason: string) => void): Promise<IncentiveLike>;
  processStateful(store: unknown, incentive: ExportedIncentive): Promise<IncentiveLike>;
  params(): unknown;
}
interface StoredMeta {
  key: string;
  value: number;
  datetime: Date;
}
interface StoreLike {
  store(lifetime: number): Promise<StoredMeta[]>;
}

export interface IsoEngine {
  Policy: { import(data: unknown): Promise<PolicyLike> };
  MetadataStore: new (repository?: unknown) => StoreLike;
  InMemoryMetadataRepository: new () => unknown;
  MetadataLifetime: Record<string, number>;
}

export type IsoRow = Array<number | string | null>;
export interface IsoResult {
  params: unknown;
  rows: IsoRow[];
  stores: Array<Array<[string, number, string]>>;
  full?: unknown[];
}

const LIFETIMES = ["Carpool", "Day", "Month", "Always", "Year"];

export function canonical(value: unknown): unknown {
  if (value instanceof Date) return value.toISOString();
  if (typeof value === "function") return "[fn]";
  if (typeof value === "number" && !Number.isFinite(value)) return String(value);
  if (value instanceof Map) return [...value.entries()].map(([k, v]) => [canonical(k), canonical(v)]);
  if (value instanceof Set) return [...value].map(canonical);
  if (Array.isArray(value)) return value.map(canonical);
  if (value && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value).sort()) {
      const v = (value as Record<string, unknown>)[key];
      if (v !== undefined) out[key] = canonical(v);
    }
    return out;
  }
  return value;
}

export function toCarpool(c: IsoCarpool, positions: IsoPosition[], journeyId: string): Record<string, unknown> {
  const { t, ...rest } = c;
  return {
    ...rest,
    datetime: new Date(t),
    operator_journey_id: journeyId,
    operator_trip_id: journeyId,
    start: c.start < 0 ? null : { ...positions[c.start] },
    end: c.end < 0 ? null : { ...positions[c.end] },
    operator_siret: c.operator_siret ?? undefined,
    operator_incentives: c.operator_incentives?.map(([siret, amount]) => ({ siret, amount })),
  };
}

function errorTag(e: unknown): string {
  return e instanceof Error ? `!${e.constructor.name}:${e.message}` : `!${String(e)}`;
}

function localDay(t: number): number {
  return Math.floor((t + parisOffset(t)) / 86_400_000);
}

function dump(stored: StoredMeta[]): Array<[string, number, string]> {
  return stored.map((m) => [m.key, m.value, new Date(m.datetime).toISOString()]);
}

export async function replayCase(
  engine: IsoEngine,
  c: IsoCase,
  index: number,
  positions: IsoPosition[],
  verbose = false,
): Promise<IsoResult> {
  const policy = await engine.Policy.import({
    _id: index + 1,
    territory_id: 1,
    territory_selector: c.policy.territory_selector,
    name: `iso ${c.handler}`,
    start_date: new Date(c.policy.start_date),
    end_date: new Date(c.policy.end_date),
    tz: "Europe/Paris",
    handler: c.handler,
    status: "active",
    incentive_sum: 0,
    max_amount: c.policy.max_amount,
    perimeters: c.policy.perimeters?.map((p) => ({
      ...p,
      valid_from: new Date(p.valid_from),
      valid_to: p.valid_to === null ? null : new Date(p.valid_to),
    })),
  });
  const result: IsoResult = { params: canonical(policy.params()), rows: [], stores: [] };
  const full: unknown[] = [];
  const repository = new engine.InMemoryMetadataRepository();
  let store = new engine.MetadataStore(c.mode === "finalize" ? repository : undefined);
  let day: number | undefined;

  for (const [i, raw] of c.carpools.entries()) {
    if (c.mode === "finalize" && day !== undefined && localDay(raw.t) !== day) {
      result.stores.push(dump(await store.store(engine.MetadataLifetime.Carpool)));
      store = new engine.MetadataStore(repository);
    }
    day = localDay(raw.t);

    let reason: string | null = null;
    let stateless: ExportedIncentive;
    try {
      const carpool = toCarpool(raw, positions, `${index}-${i}`);
      stateless = (await policy.processStateless(carpool, (r) => reason = r)).export();
    } catch (e) {
      result.rows.push([null, errorTag(e)]);
      continue;
    }
    if (verbose) full.push(canonical(stateless));
    if (c.mode === "stateless") {
      result.rows.push([stateless.statelessAmount, reason]);
      continue;
    }
    try {
      const stateful = (await policy.processStateful(store, { ...stateless, _id: i + 1 })).export();
      if (verbose) full.push(canonical(stateful));
      result.rows.push([stateless.statelessAmount, reason, stateful.statefulAmount, stateful.state, stateful.status]);
    } catch (e) {
      result.rows.push([stateless.statelessAmount, reason, errorTag(e)]);
    }
  }

  if (c.mode === "finalize") {
    result.stores.push(dump(await store.store(engine.MetadataLifetime.Carpool)));
  } else if (c.mode === "stateful") {
    for (const name of LIFETIMES) {
      result.stores.push(dump(await store.store(engine.MetadataLifetime[name])));
    }
  }
  if (verbose) result.full = full;
  return result;
}
