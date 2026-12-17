// Deterministic generator of engine inputs, built from the handler source (codes, thresholds, dates).

export interface IsoPosition {
  arr?: string | null;
  com?: string | null;
  aom?: string | null;
  epci?: string | null;
  dep?: string | null;
  reg?: string | null;
  country?: string | null;
}

export interface IsoCarpool {
  t: number;
  distance: number;
  seats: number;
  operator_uuid: string;
  operator_id: number;
  operator_class: string;
  passenger_is_over_18: boolean | null;
  driver_has_travel_pass: boolean;
  passenger_has_travel_pass: boolean;
  driver_revenue: number;
  passenger_contribution: number;
  driver_identity_key: string;
  passenger_identity_key: string;
  start: number;
  end: number;
  start_lat: number;
  start_lon: number;
  end_lat: number;
  end_lon: number;
  operator_siret: string | null;
  operator_incentives: Array<[string, number]> | null;
}

export const CARPOOL_FIELDS = [
  "t",
  "distance",
  "seats",
  "operator_uuid",
  "operator_id",
  "operator_class",
  "passenger_is_over_18",
  "driver_has_travel_pass",
  "passenger_has_travel_pass",
  "driver_revenue",
  "passenger_contribution",
  "driver_identity_key",
  "passenger_identity_key",
  "start",
  "end",
  "start_lat",
  "start_lon",
  "end_lat",
  "end_lon",
  "operator_siret",
  "operator_incentives",
] as const satisfies ReadonlyArray<keyof IsoCarpool>;

// operator_uuid is stored as an index into the fixture operator table
export function encodeCarpool(c: IsoCarpool, operators: string[]): unknown[] {
  return CARPOOL_FIELDS.map((f) => f === "operator_uuid" ? operators.indexOf(c.operator_uuid) : c[f]);
}

export function decodeCarpool(row: unknown[], operators: string[]): IsoCarpool {
  return Object.fromEntries(
    CARPOOL_FIELDS.map((f, i) => [f, f === "operator_uuid" ? operators[row[i] as number] : row[i]]),
  ) as unknown as IsoCarpool;
}

export interface IsoPerimeter {
  version: number;
  arr: string[];
  valid_from: number;
  valid_to: number | null;
}

export interface IsoPolicy {
  start_date: number;
  end_date: number;
  max_amount: number;
  territory_selector: Record<string, string[]>;
  perimeters?: IsoPerimeter[];
}

export type IsoMode = "stateless" | "stateful" | "finalize";

export interface IsoCase {
  handler: string;
  mode: IsoMode;
  policy: IsoPolicy;
  carpools: IsoCarpool[];
}

export interface HandlerSpec {
  id: string;
  start: string;
  end: string;
  sources: string[];
}

export interface GeneratorInput {
  handlers: HandlerSpec[];
  operators: Record<string, string>;
  seed: number;
  counts: { stateless: number; perimeters: number; stateful: number; finalize: number };
}

const HOUR = 3_600_000;
const DAY = 24 * HOUR;

export function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

class Rng {
  private next: () => number;
  constructor(seed: number) {
    this.next = mulberry32(seed);
  }
  float(): number {
    return this.next();
  }
  int(min: number, max: number): number {
    return min + Math.floor(this.next() * (max - min + 1));
  }
  bool(p = 0.5): boolean {
    return this.next() < p;
  }
  pick<T>(list: readonly T[]): T {
    return list[Math.floor(this.next() * list.length)];
  }
}

function hashString(s: string): number {
  let h = 2166136261;
  for (let i = 0; i < s.length; i++) {
    h = Math.imul(h ^ s.charCodeAt(i), 16777619);
  }
  return h >>> 0;
}

function uniq<T>(list: T[]): T[] {
  return [...new Set(list)];
}

function lastSunday(year: number, month: number): number {
  const d = new Date(Date.UTC(year, month + 1, 0));
  return d.getUTCDate() - d.getUTCDay();
}

// EU rule: summer time from last Sunday of March 01:00 UTC to last Sunday of October 01:00 UTC
export function parisOffset(utc: number): number {
  const year = new Date(utc).getUTCFullYear();
  const from = Date.UTC(year, 2, lastSunday(year, 2), 1);
  const to = Date.UTC(year, 9, lastSunday(year, 9), 1);
  return utc >= from && utc < to ? 2 * HOUR : HOUR;
}

export function parisLocal(year: number, month: number, day: number, hour = 0, minute = 0, second = 0, ms = 0): number {
  const naive = Date.UTC(year, month, day, hour, minute, second, ms);
  return naive - parisOffset(naive - parisOffset(naive - HOUR));
}

function easter(year: number): [number, number] {
  const a = year % 19;
  const b = Math.floor(year / 100);
  const c = year % 100;
  const d = Math.floor(b / 4);
  const e = b % 4;
  const f = Math.floor((b + 8) / 25);
  const g = Math.floor((b - f + 1) / 3);
  const h = (19 * a + b - d - g + 15) % 30;
  const i = Math.floor(c / 4);
  const k = c % 4;
  const l = (32 + 2 * e + 2 * i - h - k) % 7;
  const m = Math.floor((a + 11 * h + 22 * l) / 451);
  const month = Math.floor((h + l - 7 * m + 114) / 31);
  const day = ((h + l - 7 * m + 114) % 31) + 1;
  return [month - 1, day];
}

function publicHolidays(year: number): Array<[number, number]> {
  const [em, ed] = easter(year);
  const e = Date.UTC(year, em, ed);
  const rel = (n: number): [number, number] => {
    const d = new Date(e + n * DAY);
    return [d.getUTCMonth(), d.getUTCDate()];
  };
  return [[0, 1], rel(1), [4, 1], [4, 8], rel(39), rel(50), [6, 14], [7, 15], [10, 1], [10, 11], [11, 25]];
}

interface Extracted {
  sirens: string[];
  declared: string[];
  insee: string[];
  deps: string[];
  foreign: string[];
  distances: number[];
  dates: number[];
  coords: Array<[number, number]>;
  operators: string[];
}

function extract(sources: string[], operators: Record<string, string>): Extracted {
  const text = sources.join("\n");
  const all = (re: RegExp) => [...text.matchAll(re)].map((m) => m[1]);
  const codes = uniq(all(/["'](\d{5}|2[AB]\d{3})["']/g));
  const dates: number[] = [];
  for (const s of all(/new Date\(\s*["']([^"']+)["']/g)) {
    const t = Date.parse(s);
    if (!Number.isNaN(t)) dates.push(t);
  }
  for (const s of all(/["'](\d{4}-\d{2}-\d{2})["']/g)) {
    const [y, m, d] = s.split("-").map(Number);
    dates.push(parisLocal(y, m - 1, d), parisLocal(y, m - 1, d, 23, 59, 59, 999));
  }
  const distances = all(/\b(\d{1,3}(?:_\d{3})+|\d{3,6})\b/g)
    .map((s) => Number(s.replaceAll("_", "")))
    .filter((n) => n >= 500 && n <= 200_000);
  const coords = [...text.matchAll(/\[\s*(-?\d+\.\d+),\s*(-?\d+\.\d+),?\s*\]/g)]
    .map((m) => [Number(m[1]), Number(m[2])] as [number, number]);
  const opNames = uniq(all(/OperatorsEnum\.([A-Z0-9_]+)/g));
  return {
    sirens: uniq(all(/["'](\d{9})["']/g)),
    declared: uniq(all(/siren\w*["']?\s*[:=]\s*["'](\d{9})["']/gi)),
    insee: codes.filter((c) => !c.startsWith("99")),
    deps: uniq(all(/["'](\d{2}|2[AB]|97\d)["']/g)),
    foreign: codes.filter((c) => c.startsWith("99")),
    distances: uniq(distances),
    dates: uniq(dates),
    coords,
    operators: opNames.map((n) => operators[n]).filter(Boolean),
  };
}

const FOREIGN = ["99140", "99134", "99109", "99131", "99127"];
const REGIONS = ["11", "24", "27", "28", "32", "44", "52", "53", "75", "76", "84", "93", "94"];
const AMOUNTS = [0, 1, 49, 50, 51, 99, 100, 101, 149, 150, 151, 199, 200, 201, 250, 299, 300, 301, 500];

function boundaryInstants(start: number, end: number, extracted: number[]): number[] {
  const out: number[] = [start, start - 1, start + 1, end, end - 1, end + 1];
  for (const d of extracted) out.push(d, d - 1, d + 1, d - HOUR, d + HOUR, d - DAY, d + DAY);
  const y0 = new Date(start).getUTCFullYear() - 1;
  const y1 = new Date(end).getUTCFullYear() + 1;
  for (let y = y0; y <= y1; y++) {
    for (const m of [2, 9]) {
      const switchAt = Date.UTC(y, m, lastSunday(y, m), 1);
      for (const delta of [-HOUR - 1, -HOUR, -1, 0, 1, 30 * 60_000, HOUR, 2 * HOUR, 22 * HOUR, 23 * HOUR - 1]) {
        out.push(switchAt + delta);
      }
    }
    for (let m = 0; m < 12; m++) {
      const first = parisLocal(y, m, 1);
      out.push(first, first - 1, first + 1, Date.UTC(y, m, 1), Date.UTC(y, m, 1) - 1);
    }
    out.push(parisLocal(y, 11, 31, 23, 59, 59, 999), parisLocal(y, 11, 31, 12), Date.UTC(y, 11, 31, 23, 30));
    for (const [m, d] of publicHolidays(y)) {
      out.push(
        parisLocal(y, m, d),
        parisLocal(y, m, d, 8),
        parisLocal(y, m, d, 23, 59, 59, 999),
        parisLocal(y, m, d) - 1,
      );
    }
  }
  return uniq(out).filter((t) => t >= start - 40 * DAY && t <= end + 40 * DAY);
}

function hourBoundary(rng: Rng, around: number): number {
  const d = new Date(around + parisOffset(around));
  const h = rng.int(0, 23);
  const base = parisLocal(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate(), h);
  return base + rng.pick([-1, 0, 1, 59 * 60_000 + 59_999, 30 * 60_000]);
}

class HandlerGenerator {
  private rng: Rng;
  private ex: Extracted;
  private start: number;
  private end: number;
  private instants: number[];
  private distances: number[];
  private ops: string[];
  private otherOps: string[];
  private opIds: Map<string, number>;
  private positions: IsoPosition[] = [];
  private positionKeys = new Map<string, number>();

  constructor(
    spec: HandlerSpec,
    operators: Record<string, string>,
    seed: number,
    positions: Map<string, number>,
    list: IsoPosition[],
  ) {
    this.rng = new Rng(seed ^ hashString(spec.id));
    this.ex = extract(spec.sources, operators);
    this.start = Date.parse(spec.start);
    this.end = Date.parse(spec.end);
    this.instants = boundaryInstants(this.start, this.end, this.ex.dates);
    const d = this.ex.distances;
    this.distances = uniq([0, 1, 999, 1_000, 1_001, ...d.flatMap((n) => [n - 1, n, n + 1])]).sort((a, b) => a - b);
    const allOps = Object.values(operators).sort();
    this.ops = this.ex.operators.length ? this.ex.operators : allOps.slice(0, 2);
    this.otherOps = [
      ...allOps.filter((o) => !this.ops.includes(o)).slice(0, 3),
      "00000000-0000-4000-8000-000000000000",
    ];
    this.opIds = new Map(allOps.map((o, i) => [o, i + 1]));
    this.positionKeys = positions;
    this.positions = list;
  }

  private positionIndex(p: IsoPosition | null): number {
    if (!p) return -1;
    const key = JSON.stringify(p);
    let i = this.positionKeys.get(key);
    if (i === undefined) {
      i = this.positions.length;
      this.positions.push(p);
      this.positionKeys.set(key, i);
    }
    return i;
  }

  private inside(): IsoPosition {
    const r = this.rng;
    const s = this.ex.sirens.length ? this.ex.sirens : ["200000001"];
    const c = this.ex.insee.length ? this.ex.insee : ["01001"];
    const com = r.bool(0.7) ? r.pick(c) : `${r.int(10, 95)}${r.int(100, 999)}`;
    const deps = this.ex.deps.length ? this.ex.deps : REGIONS;
    return {
      arr: r.bool(0.9) ? com : r.pick(c),
      com,
      aom: r.bool(0.9) ? r.pick(s) : `2${r.int(10_000_000, 99_999_999)}`,
      epci: r.bool(0.8) ? r.pick(s) : `2${r.int(10_000_000, 99_999_999)}`,
      dep: r.bool(0.5) ? r.pick(deps) : com.slice(0, 2),
      reg: r.bool(0.6) ? r.pick(deps) : r.pick(REGIONS),
      country: "XXXXX",
    };
  }

  private outside(): IsoPosition {
    const r = this.rng;
    const com = `${r.int(10, 95)}${r.int(100, 999)}`;
    return {
      arr: com,
      com,
      aom: `2${r.int(10_000_000, 99_999_999)}`,
      epci: `2${r.int(10_000_000, 99_999_999)}`,
      dep: com.slice(0, 2),
      reg: r.pick(REGIONS),
      country: "XXXXX",
    };
  }

  private foreign(): IsoPosition {
    const code = this.rng.pick([...this.ex.foreign, ...FOREIGN]);
    return this.rng.bool(0.5)
      ? { country: code }
      : { arr: null, com: null, aom: null, epci: null, dep: null, reg: null, country: code };
  }

  private pools?: { inside: IsoPosition[]; outside: IsoPosition[]; foreign: IsoPosition[] };

  private position(pInside: number): IsoPosition | null {
    this.pools ??= {
      inside: Array.from({ length: 150 }, () => this.inside()),
      outside: Array.from({ length: 40 }, () => this.outside()),
      foreign: Array.from({ length: 10 }, () => this.foreign()),
    };
    const x = this.rng.float();
    if (x < 0.01) return null;
    if (x < 0.01 + pInside) return this.rng.pick(this.pools.inside);
    if (x < 0.93) return this.rng.pick(this.pools.outside);
    return this.rng.pick(this.pools.foreign);
  }

  private coord(near = false): [number, number] {
    const r = this.rng;
    if (this.ex.coords.length && r.bool(0.85)) {
      const [lon, lat] = r.pick(this.ex.coords);
      if (near && r.bool(0.4)) {
        const u = r.float() * 0.6;
        const [clon, clat] = this.centroid();
        return [round6(lat + (clat - lat) * u), round6(lon + (clon - lon) * u)];
      }
      const j = near || r.bool(0.5) ? 0.0002 : 0.02;
      return [round6(lat + (r.float() - 0.5) * j), round6(lon + (r.float() - 0.5) * j)];
    }
    return [round6(42 + r.float() * 9), round6(-4.5 + r.float() * 12.5)];
  }

  private centroid(): [number, number] {
    const n = this.ex.coords.length;
    return [this.ex.coords.reduce((s, c) => s + c[0], 0) / n, this.ex.coords.reduce((s, c) => s + c[1], 0) / n];
  }

  private distance(): number {
    const r = this.rng;
    return r.bool(0.6) ? r.pick(this.distances) : r.int(0, 120_000);
  }

  private instant(window?: [number, number]): number {
    const r = this.rng;
    const [a, b] = window ?? [this.start - 10 * DAY, this.end + 10 * DAY];
    const pool = window ? this.instants.filter((t) => t >= a && t <= b) : this.instants;
    const x = r.float();
    if (x < 0.35 && pool.length) return r.pick(pool);
    const t = a + Math.floor(r.float() * (b - a));
    return x < 0.6 ? hourBoundary(r, t) : t;
  }

  private siret(declared = false): string {
    const r = this.rng;
    const siren = declared && this.ex.declared.length && r.bool(0.6)
      ? r.pick(this.ex.declared)
      : this.ex.sirens.length && r.bool(0.8)
      ? r.pick(this.ex.sirens)
      : `${r.int(100_000_000, 999_999_999)}`;
    return `${siren}${String(r.int(1, 99_999)).padStart(5, "0")}`;
  }

  // eligible: biased towards trips that pass the exclusions, to exercise limits
  carpool(opts: {
    window?: [number, number];
    drivers: number;
    passengers: number;
    pInside: number;
    pOp: number;
    eligible?: boolean;
  }): IsoCarpool {
    const e = !!opts.eligible;
    const r = this.rng;
    const operator = r.bool(opts.pOp) ? r.pick(this.ops) : r.pick(this.otherOps);
    const start = this.position(opts.pInside);
    const end = r.bool(0.15) ? start : this.position(opts.pInside);
    const [start_lat, start_lon] = this.coord(e);
    const [end_lat, end_lon] = this.coord(e);
    const operator_siret = r.bool(0.8) ? this.siret() : null;
    const incentives: Array<[string, number]> | null = r.bool(0.15) ? null : Array.from({ length: r.int(0, 3) }, () =>
      [
        r.bool(0.2) && operator_siret ? operator_siret : this.siret(e),
        r.bool(0.5) ? r.pick(AMOUNTS) : r.int(0, 1_500),
      ] as [string, number]);
    return {
      t: this.instant(opts.window),
      distance: e && r.bool(0.7) ? r.int(2_000, 60_000) : this.distance(),
      seats: e ? r.pick([1, 1, 1, 2, 3]) : r.pick([1, 1, 1, 1, 1, 2, 2, 3, 4, 0, 8]),
      operator_uuid: operator,
      operator_id: this.opIds.get(operator) ?? 999,
      operator_class: e ? r.pick(["C", "C", "B"]) : r.pick(["C", "C", "C", "B", "B", "A", ""]),
      passenger_is_over_18: e ? true : r.pick([true, true, true, false, null]),
      driver_has_travel_pass: r.bool(0.3),
      passenger_has_travel_pass: r.bool(0.3),
      driver_revenue: r.bool(0.7) ? r.pick(AMOUNTS) : r.int(0, 2_000),
      passenger_contribution: r.bool(0.7) ? r.pick(AMOUNTS) : r.int(0, 2_000),
      driver_identity_key: `d${r.int(1, opts.drivers)}`,
      passenger_identity_key: `p${r.int(1, opts.passengers)}`,
      start: this.positionIndex(start),
      end: this.positionIndex(end),
      start_lat,
      start_lon,
      end_lat,
      end_lon,
      operator_siret,
      operator_incentives: incentives,
    };
  }

  window(days: number): [number, number] {
    const span = Math.max(this.end - this.start - days * DAY, DAY);
    const a = this.start + Math.floor(this.rng.float() * span);
    return [a, a + days * DAY];
  }

  perimeters(): IsoPerimeter[] {
    const r = this.rng;
    const codes = this.ex.insee.length ? this.ex.insee : ["01001"];
    const half = (n: number) => uniq(Array.from({ length: Math.min(n, codes.length) }, () => r.pick(codes)));
    const mid = this.start + Math.floor((this.end - this.start) / 2);
    return [
      { version: 1, arr: half(40), valid_from: this.start, valid_to: mid },
      { version: 2, arr: half(40), valid_from: mid, valid_to: null },
    ];
  }

  get bounds(): [number, number] {
    return [this.start, this.end];
  }
}

const round6 = (n: number) => Math.round(n * 1e6) / 1e6;

const byTime = (a: IsoCarpool, b: IsoCarpool) => a.t - b.t;

export function generate(input: GeneratorInput): { positions: IsoPosition[]; cases: IsoCase[] } {
  const positions: IsoPosition[] = [];
  const keys = new Map<string, number>();
  const cases: IsoCase[] = [];
  const { counts } = input;
  for (const spec of input.handlers) {
    const g = new HandlerGenerator(spec, input.operators, input.seed, keys, positions);
    const [start_date, end_date] = g.bounds;
    const policy = (max_amount: number): IsoPolicy => ({
      start_date,
      end_date,
      max_amount,
      territory_selector: { country: ["XXXXX"] },
    });
    const loose = { drivers: 500, passengers: 500, pInside: 0.6, pOp: 0.8 };
    cases.push({
      handler: spec.id,
      mode: "stateless",
      policy: policy(1_000_000_00),
      carpools: Array.from({ length: counts.stateless }, () => g.carpool(loose)),
    });
    cases.push({
      handler: spec.id,
      mode: "stateless",
      policy: { ...policy(1_000_000_00), territory_selector: {}, perimeters: g.perimeters() },
      carpools: Array.from({ length: counts.perimeters }, () => g.carpool(loose)),
    });
    const statefulWindow = {
      drivers: 6,
      passengers: 10,
      pInside: 0.95,
      pOp: 0.97,
      eligible: true,
      window: g.window(75),
    };
    cases.push({
      handler: spec.id,
      mode: "stateful",
      policy: policy(40_00),
      carpools: Array.from({ length: counts.stateful }, () => g.carpool(statefulWindow)).sort(byTime),
    });
    const finalizeWindow = { ...statefulWindow, window: g.window(45) };
    cases.push({
      handler: spec.id,
      mode: "finalize",
      policy: policy(1_000_000_00),
      carpools: Array.from({ length: counts.finalize }, () => g.carpool(finalizeWindow)).sort(byTime),
    });
  }
  return { positions, cases };
}
