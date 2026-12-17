import process from "node:process";

// Fuzz déterministe : graine fixe, FUZZ_SEED et FUZZ_RUNS pour rejouer ou allonger un run.
export function fuzzRuns(fallback: number): number {
  const n = parseInt(process.env.FUZZ_RUNS ?? "", 10);
  return Number.isSafeInteger(n) && n > 0 ? n : fallback;
}

export function fuzzSeed(): number {
  const n = parseInt(process.env.FUZZ_SEED ?? "", 10);
  return Number.isSafeInteger(n) ? n >>> 0 : 0x5eed;
}

// mulberry32
export class Rng {
  private state: number;
  constructor(seed: number) {
    this.state = seed >>> 0;
  }

  next(): number {
    this.state = (this.state + 0x6d2b79f5) >>> 0;
    let t = this.state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  }

  int(min: number, max: number): number {
    return min + Math.floor(this.next() * (max - min + 1));
  }

  bool(p = 0.5): boolean {
    return this.next() < p;
  }

  pick<T>(items: readonly T[]): T {
    return items[this.int(0, items.length - 1)];
  }
}

export const NASTY_KEYS = [
  "__proto__",
  "constructor",
  "prototype",
  "toString",
  "valueOf",
  "hasOwnProperty",
  "",
  "\u0000",
];

export const NASTY_STRINGS: readonly string[] = [
  "",
  " ",
  "\u0000",
  "a\u0000b",
  "\ud800",
  "\udfff",
  "‮",
  "﻿",
  "😀",
  "NaN",
  "Infinity",
  "-Infinity",
  "1e309",
  "-0",
  "0x10",
  "9007199254740993",
  "true",
  "null",
  "undefined",
  "[object Object]",
  "__proto__",
  "constructor",
  "=1+1",
  "@SUM(A1)",
  "<script>alert(1)</script>",
  "' OR 1=1 --",
  "${7*7}",
  "%00",
  "%ff",
  "../../etc/passwd",
  "2024-02-30T00:00:00Z",
  "2024-03-31T02:30:00+01:00",
  "2024-10-27T02:30:00+02:00",
  "2024-12-31T23:59:60Z",
  "0000-01-01T00:00:00Z",
  "9999-12-31T23:59:59.999999999Z",
  "+275760-09-13T00:00:00Z",
  "2024-01-01",
  "2024-01-01T00:00:00",
  "2024-01-01 00:00:00Z",
  "+33612345678",
  "0612345678",
  "+",
  "00000000000000",
  "a".repeat(257),
  "é".repeat(300),
  "\u0000".repeat(64),
  "0".repeat(10_000),
];

export const NASTY_NUMBERS: readonly number[] = [
  0,
  -0,
  1,
  -1,
  0.5,
  1e-7,
  -1e-7,
  2147483647,
  2147483648,
  -2147483649,
  Number.MAX_SAFE_INTEGER,
  Number.MAX_SAFE_INTEGER + 2,
  Number.MIN_SAFE_INTEGER,
  Number.MAX_VALUE,
  -Number.MAX_VALUE,
  Number.MIN_VALUE,
  1e21,
  90.0000001,
  -180.0000001,
];

export function nested(depth: number, kind: "array" | "object"): unknown {
  let v: unknown = 1;
  for (let i = 0; i < depth; i++) v = kind === "array" ? [v] : { a: v };
  return v;
}

export function nastyValue(rng: Rng): unknown {
  switch (rng.int(0, 10)) {
    case 0:
    case 1:
    case 2:
      return rng.pick(NASTY_STRINGS);
    case 3:
    case 4:
      return rng.pick(NASTY_NUMBERS);
    case 5:
      return rng.pick([null, true, false, [], {}]);
    case 6:
      return rng.pick(["x", "0", "😀", "\u0000"]).repeat(rng.pick([1_000, 100_000]));
    case 7:
      // Profondeur modeste : jusqu'à trois mutations s'empilent sous la limite de pile de JSON.stringify et structuredClone.
      return nested(rng.pick([32, 200]), rng.bool() ? "array" : "object");
    case 8:
      return Array.from({ length: rng.pick([21, 1_000, 10_000]) }, () => rng.int(0, 9));
    case 9:
      return JSON.parse(`{${JSON.stringify(rng.pick(NASTY_KEYS))}:{"polluted":1}}`);
    default:
      return randomString(rng, rng.int(0, 40));
  }
}

export function randomString(rng: Rng, length: number): string {
  let s = "";
  for (let i = 0; i < length; i++) {
    s += rng.bool(0.8) ? String.fromCharCode(rng.int(0x20, 0x7e)) : String.fromCodePoint(rng.int(0, 0x10ffff));
  }
  return s;
}

type Schema = Record<string, unknown>;
type MacroResolver = (name: string) => Schema;

// Valeurs candidates pour les motifs : la première qui correspond est retenue.
const PATTERN_SAMPLES = [
  "2024-06-01T10:00:00Z",
  "2024-06-01T10:00:00.123+02:00",
  "2024-06-01",
  "a".repeat(64).replace(/a/g, "f"),
  "8d4ba1fd-2f4a-4a3e-9d6f-0a8a9a6c2f11",
  "+3361234567",
  "+33612345678",
  "operator_123",
  "ABC-123",
  "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2lnbmF0dXJlc2lnbmF0dXJl",
  "dGVzdA==",
  "12345678901234",
  "123456789",
  "75056",
  "W123456789",
  "plain text",
];

const FORMAT_SAMPLES: Record<string, string[]> = {
  "date-time": ["2024-06-01T10:00:00Z", "2024-06-01T10:00:00.000+02:00"],
  date: ["2024-06-01"],
  uuid: ["8d4ba1fd-2f4a-4a3e-9d6f-0a8a9a6c2f11"],
  email: ["test@example.com"],
  uri: ["https://example.com/a"],
  siret: ["12345678901234"],
  siren: ["123456789"],
  nic: ["12345"],
  insee: ["75056", "2A004"],
  postcode: ["75001"],
  country: ["XXXXX", "99100"],
  department: ["75", "2A", "971"],
  naf: ["4932Z"],
  rna: ["W123456789"],
  euvat: ["FR12345678901"],
  phone: ["+33612345678", "0612345678"],
  phonetrunc: ["+336123456"],
  objectid: ["507f1f77bcf86cd799439011"],
};

// Valeur plausible pour un schéma JSON (mots-clés courants seulement) : point de départ des mutations.
export function fromSchema(rng: Rng, schema: unknown, macro: MacroResolver, depth = 0): unknown {
  if (!schema || typeof schema !== "object" || depth > 12) return rng.pick(["x", 1, null]);
  let s = schema as Schema;
  if (typeof s.macro === "string") s = { ...macro(s.macro), ...s, macro: undefined };
  if ("const" in s) return s.const;
  if (Array.isArray(s.enum)) return rng.pick(s.enum);
  if ("default" in s && rng.bool(0.1)) return s.default;
  for (const k of ["anyOf", "oneOf"] as const) {
    if (Array.isArray(s[k])) return fromSchema(rng, rng.pick(s[k] as unknown[]), macro, depth + 1);
  }
  if (Array.isArray(s.allOf)) {
    const merged = (s.allOf as Schema[]).reduce<Schema>((acc, sub) => {
      const expanded = typeof sub.macro === "string" ? { ...macro(sub.macro), ...sub } : sub;
      return { ...acc, ...expanded, pattern: acc.pattern ?? expanded.pattern };
    }, {});
    return fromSchema(rng, merged, macro, depth + 1);
  }
  const type = Array.isArray(s.type) ? rng.pick(s.type as string[]) : s.type;
  switch (type) {
    case "object": {
      const props = (s.properties ?? {}) as Record<string, unknown>;
      const required = new Set((s.required ?? []) as string[]);
      const out: Record<string, unknown> = {};
      for (const [k, sub] of Object.entries(props)) {
        if (required.has(k) || rng.bool(0.6)) out[k] = fromSchema(rng, sub, macro, depth + 1);
      }
      return out;
    }
    case "array": {
      const min = Number(s.minItems ?? 0);
      const max = Math.min(Number(s.maxItems ?? min + 3), min + 3);
      return Array.from({ length: rng.int(min, max) }, (_, i) => {
        const v = fromSchema(rng, s.items, macro, depth + 1);
        return v && typeof v === "object" && !Array.isArray(v) && "index" in v ? { ...v, index: i } : v;
      });
    }
    case "integer":
    case "number": {
      const min = Number(s.minimum ?? (s.exclusiveMinimum !== undefined ? Number(s.exclusiveMinimum) + 1 : 0));
      const max = Number(s.maximum ?? min + 1000);
      const v = rng.int(Math.ceil(min), Math.floor(Math.min(max, min + 1e6)));
      return type === "number" && rng.bool(0.3) && v < max ? v + 0.25 : v;
    }
    case "boolean":
      return rng.bool();
    case "null":
      return null;
    case "string":
    default: {
      if (typeof s.format === "string" && FORMAT_SAMPLES[s.format]) return rng.pick(FORMAT_SAMPLES[s.format]);
      if (typeof s.pattern === "string") {
        const re = new RegExp(s.pattern, "u");
        const hit = PATTERN_SAMPLES.filter((c) => re.test(c));
        if (hit.length) return rng.pick(hit);
      }
      const min = Number(s.minLength ?? 1);
      const max = Number(s.maxLength ?? min + 16);
      let str = "";
      const len = rng.int(min, Math.min(max, min + 16));
      while (str.length < len) str += rng.pick(["a", "b", "1", "_", "Z"]);
      return str;
    }
  }
}

type Path = (string | number)[];

function paths(value: unknown, prefix: Path = [], out: Path[] = [], depth = 0): Path[] {
  out.push(prefix);
  if (depth > 8 || !value || typeof value !== "object") return out;
  for (const [k, v] of Object.entries(value)) {
    paths(v, [...prefix, Array.isArray(value) ? Number(k) : k], out, depth + 1);
  }
  return out;
}

function clone(value: unknown): unknown {
  return value === undefined ? undefined : structuredClone(value);
}

function setAt(root: unknown, path: Path, value: unknown, op: "set" | "delete" | "add"): unknown {
  if (!path.length) return value;
  let node = root as Record<string | number, unknown>;
  for (const k of path.slice(0, -1)) node = node[k] as Record<string | number, unknown>;
  const last = path[path.length - 1];
  if (op === "delete") {
    if (Array.isArray(node)) node.splice(Number(last), 1);
    else delete node[last];
  } else if (op === "add" && node && typeof node === "object" && !Array.isArray(node)) {
    // defineProperty : une clé __proto__ devient propre, comme après JSON.parse
    Object.defineProperty(node, rngKey(last), { value, enumerable: true, writable: true, configurable: true });
  } else {
    node[last] = value;
  }
  return root;
}

function rngKey(seed: string | number): string {
  return NASTY_KEYS[String(seed).length % NASTY_KEYS.length];
}

// Une à trois mutations sur une copie : remplacement par une valeur hostile, suppression, clé hostile, changement de type.
export function mutate(rng: Rng, value: unknown): unknown {
  let out = clone(value);
  const n = rng.int(1, 3);
  for (let i = 0; i < n; i++) {
    const candidates = paths(out);
    const path = rng.pick(candidates);
    switch (rng.int(0, 5)) {
      case 0:
        out = setAt(out, path, undefined, path.length ? "delete" : "set");
        break;
      case 1: {
        const objects = candidates.filter((p) => {
          const v = readAt(out, p);
          return v !== null && typeof v === "object" && !Array.isArray(v);
        });
        if (objects.length) out = setAt(out, [...rng.pick(objects), rng.int(0, 99)], nastyValue(rng), "add");
        break;
      }
      case 2:
        out = setAt(out, path, typeSwap(rng, readAt(out, path)), "set");
        break;
      default:
        out = setAt(out, path, nastyValue(rng), "set");
    }
  }
  return out;
}

function readAt(root: unknown, path: Path): unknown {
  let node = root as Record<string | number, unknown> | undefined;
  for (const k of path) node = node?.[k] as Record<string | number, unknown> | undefined;
  return node;
}

function typeSwap(rng: Rng, v: unknown): unknown {
  switch (typeof v) {
    case "number":
      return rng.pick([String(v), `${v}abc`, ` ${v}`, [v], { v }, v * 1e300, Number.isInteger(v) ? v + 0.5 : v]);
    case "string":
      return rng.pick([
        Number(v),
        [v],
        { v },
        v.toUpperCase(),
        ` ${v} `,
        `${v}\u0000`,
        v + v.slice(0, 1_000).repeat(300),
      ]);
    case "boolean":
      return rng.pick([String(v), Number(v), null]);
    default:
      return rng.pick(["", 0, null, [], {}, [v]]);
  }
}

// Instantané des prototypes natifs : toute propriété ajoutée trahit une pollution.
export function prototypeSnapshot(): string {
  return [Object.prototype, Array.prototype, Function.prototype, String.prototype]
    .map((p) => Reflect.ownKeys(p).map(String).sort().join(","))
    .join("|");
}

// Trace de pile, chemin de fichier ou nom de module dans un message destiné au client.
export function leaksInternals(text: string): boolean {
  return /\n\s+at |\/src\/|node_modules|file:\/\/|\.ts:\d+/.test(text);
}

// Chaînes adverses pour un motif : longues répétitions des caractères qu'il accepte, suivies d'un caractère refusé.
export function adversarialStrings(pattern: string, length: number): string[] {
  const alphabet = new Set<string>(["a", "0", "-", "_", ".", "@", "+", " ", "/", "=", "A", "z", "9", "X", "T", ":"]);
  for (const ch of pattern.replace(/\\[dDwWsSbBpPu](\{[^}]*\})?/g, "")) {
    if (/[\x20-\x7e]/.test(ch) && !"()[]{}?*^$|\\".includes(ch)) alphabet.add(ch);
  }
  const tails = ["\u0000", "!", "\ud800", ""];
  const out: string[] = [];
  for (const ch of alphabet) out.push(ch.repeat(length) + tails[out.length % tails.length]);
  const pairs = ["a0", "a.", "a-", "0-", "a@", "aa.", "0:", "a=", "+0"];
  for (const p of pairs) out.push(p.repeat(Math.ceil(length / p.length)) + "!");
  return out;
}

// Meilleur de N passages au-delà du seuil : une machine chargée ou un GC ne passe pas pour une lenteur de l'entrée.
export function bestOf<T>(fn: () => T, threshold: number, tries = 3): [T | undefined, number, unknown] {
  let best = elapsed(fn);
  for (let i = 1; i < tries && best[1] >= threshold; i++) {
    const next = elapsed(fn);
    if (next[1] < best[1]) best = next;
  }
  return best;
}

export async function bestOfAsync<T>(fn: () => Promise<T>, threshold: number, tries = 3): Promise<[T | Error, number]> {
  let best: [T | Error, number] = [new Error("non mesuré"), Infinity];
  for (let i = 0; i < tries && best[1] >= threshold; i++) {
    const start = performance.now();
    const value = await fn().catch((e: Error) => e);
    const ms = performance.now() - start;
    if (ms < best[1]) best = [value, ms];
  }
  return best;
}

export function elapsed<T>(fn: () => T): [T | undefined, number, unknown] {
  const start = performance.now();
  try {
    const v = fn();
    return [v, performance.now() - start, undefined];
  } catch (e) {
    return [undefined, performance.now() - start, e];
  }
}
