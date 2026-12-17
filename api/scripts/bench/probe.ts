// Preload (node --import ./probe.ts): one JSON line on stderr per interval (event loop lag, memory, pg pool wait).
import { createRequire } from "node:module";
import { createHistogram, monitorEventLoopDelay } from "node:perf_hooks";
import process from "node:process";

type PgPool = { totalCount: number; idleCount: number; waitingCount: number; connect: (...a: unknown[]) => unknown };

const intervalMs = Number(process.env.BENCH_PROBE_INTERVAL_MS ?? 1000);
const resolutionMs = 10;
const lag = monitorEventLoopDelay({ resolution: resolutionMs });
const poolWait = createHistogram();
const poolHold = createHistogram();
const pools = new Set<PgPool>();
let maxWaiting = 0;

const ms = (ns: number) => Math.round(ns / 1e4) / 100;
// the histogram includes the sampling interval itself
const lagMs = (ns: number) => Math.max(0, Math.round(ns / 1e4 - resolutionMs * 100) / 100);

function patchPg(): void {
  const pg = createRequire(`${process.cwd()}/`)("pg") as { Pool: { prototype: PgPool } };
  const connect = pg.Pool.prototype.connect;
  pg.Pool.prototype.connect = function (this: PgPool, ...args: unknown[]) {
    pools.add(this);
    const t0 = process.hrtime.bigint();
    const since = (t: bigint) => Math.max(1, Number(process.hrtime.bigint() - t));
    const done = (client?: unknown) => {
      poolWait.record(since(t0));
      const c = client as { release?: (...a: unknown[]) => unknown } | undefined;
      if (!c?.release) return;
      const t1 = process.hrtime.bigint();
      const release = c.release;
      c.release = (...a: unknown[]) => (poolHold.record(since(t1)), (c.release = release), release.apply(c, a));
    };
    const cb = args[0];
    const res = typeof cb === "function"
      ? connect.call(this, (err: unknown, client: unknown, ...r: unknown[]) => (done(client), cb(err, client, ...r)))
      : (connect.apply(this, args) as Promise<unknown>).then((c) => (done(c), c), (e) => (done(), Promise.reject(e)));
    maxWaiting = Math.max(maxWaiting, this.waitingCount);
    return res;
  };
}

try {
  patchPg();
} catch (e) {
  process.stderr.write(`[bench-probe] pg not patched: ${(e as Error).message}\n`);
}

lag.enable();
const timer = setInterval(() => {
  const { rss, heapUsed } = process.memoryUsage();
  const total = [...pools].reduce((n, p) => n + p.totalCount, 0);
  process.stderr.write(
    JSON.stringify({
      probe: Date.now(),
      rss_mb: Math.round(rss / 1048576),
      heap_mb: Math.round(heapUsed / 1048576),
      lag_p50_ms: lagMs(lag.percentile(50)),
      lag_p99_ms: lagMs(lag.percentile(99)),
      lag_max_ms: lagMs(lag.max),
      pg_total: total,
      pg_waiting_max: maxWaiting,
      pg_acquire: poolWait.count,
      pg_wait_p99_ms: poolWait.count ? ms(poolWait.percentile(99)) : 0,
      pg_wait_max_ms: poolWait.count ? ms(poolWait.max) : 0,
      pg_hold_p50_ms: poolHold.count ? ms(poolHold.percentile(50)) : 0,
      pg_hold_p99_ms: poolHold.count ? ms(poolHold.percentile(99)) : 0,
    }) + "\n",
  );
  lag.reset();
  poolWait.reset();
  poolHold.reset();
  maxWaiting = 0;
}, intervalMs);
timer.unref();
