// Open-loop HTTP load (Node builtins only): node scripts/bench/load.ts <scenario> [--rates 10,50,100] [--duration 20]
// Scenarios: create | status | list | patch | cancel | get:<path?query> | post:<path> (body: BENCH_BODY, default {}).
// Env: BENCH_API_URL, BENCH_API_VERSION (v3.5), BENCH_ACCESS_KEY + BENCH_SECRET_KEY (journeys),
//      BENCH_EMAIL + BENCH_PASSWORD (get:, via /auth/test/callback), BENCH_MAX_INFLIGHT (512).
import { createHash, randomUUID } from "node:crypto";
import process from "node:process";
import { parseArgs } from "node:util";

const base = process.env.BENCH_API_URL ?? "http://localhost:8080";
const version = process.env.BENCH_API_VERSION ?? "v3.5";
const maxInflight = Number(process.env.BENCH_MAX_INFLIGHT ?? 512);

type Req = { method: string; path: string; body?: unknown };
type Stage = { rate: number; sent: number; ok: number; errors: Record<string, number>; dropped: number; lat: number[] };

export function percentile(sorted: number[], p: number): number {
  if (!sorted.length) return 0;
  return sorted[Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)];
}

export function journey(id = randomUUID(), now = Date.now()): Record<string, unknown> {
  const identity = () => {
    const phone = `+336${String(Math.floor(Math.random() * 1e8)).padStart(8, "0")}`;
    return {
      identity_key: createHash("sha256").update(`${phone}-BEN`).digest("hex"),
      operator_user_id: randomUUID(),
      phone_trunc: phone.slice(0, -2),
    };
  };
  const start = new Date(now - 2 * 3600_000);
  return {
    operator_journey_id: id,
    operator_trip_id: randomUUID(),
    operator_class: "C",
    incentives: [],
    start: { datetime: start.toISOString(), lat: 48.73, lon: 2.27 },
    end: { datetime: new Date(start.getTime() + 1800_000).toISOString(), lat: 48.85, lon: 2.35 },
    distance: 15_000,
    driver: { identity: identity(), revenue: 300 },
    passenger: { identity: identity(), contribution: 300, seats: 1 },
  };
}

async function auth(): Promise<Record<string, string>> {
  const { BENCH_ACCESS_KEY: access_key, BENCH_SECRET_KEY: secret_key, BENCH_EMAIL, BENCH_PASSWORD } = process.env;
  if (access_key && secret_key) {
    const res = await fetch(new URL(`/${version}/auth/access_token`, base), {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ access_key, secret_key }),
    });
    const { access_token } = await res.json() as { access_token?: string };
    if (!access_token) throw new Error(`access_token: HTTP ${res.status}`);
    return { Authorization: `Bearer ${access_token}` };
  }
  if (BENCH_EMAIL && BENCH_PASSWORD) {
    const res = await fetch(new URL("/auth/test/callback", base), {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Origin: process.env.APIE2E_APP_ORIGIN ?? "https://app.covoiturage.test",
      },
      body: JSON.stringify({ email: BENCH_EMAIL, password: BENCH_PASSWORD }),
    });
    const cookie = res.headers.get("set-cookie")?.split(";")[0];
    if (!cookie) throw new Error(`login: HTTP ${res.status}`);
    // session routes are guarded by an allowed Origin
    return { Cookie: cookie, Origin: process.env.APIE2E_APP_ORIGIN ?? "https://app.covoiturage.test" };
  }
  throw new Error("BENCH_ACCESS_KEY/BENCH_SECRET_KEY or BENCH_EMAIL/BENCH_PASSWORD required");
}

async function send(headers: Record<string, string>, r: Req): Promise<number> {
  const res = await fetch(new URL(r.path, base), {
    method: r.method,
    headers: { Accept: "application/json", ...headers, ...(r.body ? { "Content-Type": "application/json" } : {}) },
    body: r.body ? JSON.stringify(r.body) : undefined,
  });
  await res.arrayBuffer();
  return res.status;
}

// Journeys created up front for status/patch/cancel, sequentially so the setup does not skew the stage.
async function seedJourneys(headers: Record<string, string>, n: number): Promise<string[]> {
  const ids: string[] = [];
  for (let i = 0; i < n; i++) {
    const id = randomUUID();
    const status = await send(headers, { method: "POST", path: `/${version}/journeys`, body: journey(id) });
    if (status === 201) ids.push(id);
  }
  return ids;
}

function requestFactory(scenario: string, ids: string[]): () => Req {
  let i = 0;
  const next = () => ids[i++ % ids.length];
  switch (scenario) {
    case "create":
      return () => ({ method: "POST", path: `/${version}/journeys`, body: journey() });
    case "status":
      return () => ({ method: "GET", path: `/${version}/journeys/${next()}` });
    case "list":
      return () => ({ method: "GET", path: `/${version}/journeys?status=ok&limit=100` });
    case "patch":
      return () => {
        const { operator_journey_id: _id, operator_trip_id: _t, driver: _d, passenger: _p, ...body } = journey();
        return { method: "PATCH", path: `/${version}/journeys/${next()}`, body };
      };
    case "cancel":
      return () => ({ method: "POST", path: `/${version}/journeys/${next()}/cancel`, body: { code: "BENCH" } });
    default:
      if (scenario.startsWith("get:")) return () => ({ method: "GET", path: scenario.slice(4) });
      if (scenario.startsWith("post:")) {
        const body = JSON.parse(process.env.BENCH_BODY ?? "{}");
        return () => ({ method: "POST", path: scenario.slice(5), body });
      }
      throw new Error(`unknown scenario ${scenario}`);
  }
}

async function runStage(headers: Record<string, string>, make: () => Req, rate: number, seconds: number) {
  const stage: Stage = { rate, sent: 0, ok: 0, errors: {}, dropped: 0, lat: [] };
  const total = Math.round(rate * seconds);
  const t0 = performance.now();
  let inflight = 0;
  const pending: Promise<void>[] = [];
  for (let n = 0; n < total; n++) {
    const due = t0 + (n * 1000) / rate;
    const wait = due - performance.now();
    if (wait > 1) await new Promise((r) => setTimeout(r, wait));
    if (inflight >= maxInflight) {
      stage.dropped++;
      continue;
    }
    inflight++;
    stage.sent++;
    pending.push(
      send(headers, make())
        .then((status) => {
          // latency counted from the scheduled time (no coordinated omission)
          stage.lat.push(performance.now() - due);
          if (status < 400) stage.ok++;
          else stage.errors[status] = (stage.errors[status] ?? 0) + 1;
        })
        .catch((e) => {
          const key = (e as Error).cause ? String(((e as Error).cause as Error).message) : "network";
          stage.errors[key] = (stage.errors[key] ?? 0) + 1;
        })
        .finally(() => inflight--),
    );
  }
  await Promise.all(pending);
  const elapsed = (performance.now() - t0) / 1000;
  const lat = stage.lat.sort((a, b) => a - b);
  return {
    rate,
    sent: stage.sent,
    ok: stage.ok,
    errors: stage.errors,
    dropped: stage.dropped,
    throughput: Math.round((stage.ok / elapsed) * 10) / 10,
    p50_ms: Math.round(percentile(lat, 50)),
    p95_ms: Math.round(percentile(lat, 95)),
    p99_ms: Math.round(percentile(lat, 99)),
  };
}

if (import.meta.main) {
  const { positionals, values } = parseArgs({
    allowPositionals: true,
    options: {
      rates: { type: "string", default: "10,50,100" },
      duration: { type: "string", default: "20" },
      seed: { type: "string", default: "200" },
    },
  });
  const scenario = positionals[0] ?? "create";
  const headers = await auth();
  const needsIds = ["status", "patch", "cancel"].includes(scenario);
  const ids = needsIds ? await seedJourneys(headers, Number(values.seed)) : [];
  if (needsIds && !ids.length) throw new Error("no journey created for the scenario");
  const make = requestFactory(scenario, ids);
  for (const rate of values.rates.split(",").map(Number)) {
    console.log(JSON.stringify({ scenario, ...await runStage(headers, make, rate, Number(values.duration)) }));
  }
}
