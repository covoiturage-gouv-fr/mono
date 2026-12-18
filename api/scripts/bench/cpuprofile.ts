// Self time of a .cpuprofile (node --cpu-prof) by bucket: node scripts/bench/cpuprofile.ts <file> [--top 15]
// (idle) = event loop waiting, mostly PostgreSQL round trips for the API commands.
import { readFileSync } from "node:fs";
import process from "node:process";
import { parseArgs } from "node:util";

type Node = { id: number; callFrame: { functionName: string; url: string; lineNumber: number } };
type Profile = { nodes: Node[]; samples: number[]; timeDeltas: number[]; startTime: number; endTime: number };

const BUCKETS: Array<[string, (url: string, fn: string) => boolean]> = [
  ["idle (attente E/S, SQL)", (_u, f) => f === "(idle)"],
  ["GC", (_u, f) => f === "(garbage collector)"],
  ["policy/engine", (u) => u.includes("/policy/engine/")],
  ["pg (driver)", (u) => /node_modules\/(pg|pg-protocol|pg-types|pg-cursor|postgres-)/.test(u)],
  ["autres node_modules", (u) => u.includes("node_modules/")],
  ["src (hors engine)", (u) => u.includes("/src/")],
  ["node: internals", (u) => u.startsWith("node:")],
  ["programme / natif", () => true],
];

export function summarize(p: Profile, top = 15) {
  const byId = new Map(p.nodes.map((n) => [n.id, n]));
  const self = new Map<number, number>();
  p.samples.forEach((id, i) => self.set(id, (self.get(id) ?? 0) + (p.timeDeltas[i] ?? 0)));
  const total = [...self.values()].reduce((a, b) => a + b, 0);
  const buckets = new Map<string, number>();
  const fns = new Map<string, number>();
  for (const [id, us] of self) {
    const { url, functionName, lineNumber } = byId.get(id)!.callFrame;
    const bucket = BUCKETS.find(([, test]) => test(url, functionName))![0];
    buckets.set(bucket, (buckets.get(bucket) ?? 0) + us);
    const key = `${functionName || "(anonymous)"} ${url.replace(/^.*\/(src|node_modules)\//, "$1/")}:${lineNumber + 1}`;
    fns.set(key, (fns.get(key) ?? 0) + us);
  }
  const row = ([k, us]: [string, number]) => ({
    name: k,
    ms: Math.round(us / 1000),
    pct: +(100 * us / total).toFixed(1),
  });
  return {
    wall_ms: Math.round((p.endTime - p.startTime) / 1000),
    buckets: [...buckets].sort((a, b) => b[1] - a[1]).map(row),
    top: [...fns].sort((a, b) => b[1] - a[1]).slice(0, top).map(row),
  };
}

if (import.meta.main) {
  const { positionals, values } = parseArgs({
    allowPositionals: true,
    options: { top: { type: "string", default: "15" } },
  });
  if (!positionals[0]) throw new Error("usage: cpuprofile.ts <file.cpuprofile>");
  const out = summarize(JSON.parse(readFileSync(positionals[0], "utf8")), Number(values.top));
  process.stdout.write(JSON.stringify(out, null, 2) + "\n");
}
