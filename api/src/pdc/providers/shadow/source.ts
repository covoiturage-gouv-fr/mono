import { readFileSync } from "node:fs";
import process from "node:process";
import pg, { type PoolConfig } from "pg";
import { isHardenedEnv, isShadowEnv } from "#/lib/env/hardened.ts";
import { stripIpv6Brackets } from "#/lib/net/index.ts";

type Env = Record<string, string | undefined>;

export function assertShadowEnv(env: Env = process.env): void {
  if (!isShadowEnv(env)) throw new Error("Commande réservée à APP_ENV=shadow");
}

// Instant ISO 8601 avec fuseau explicite, rendu en UTC.
export function parseInstant(value: string, option: string): string {
  const d = new Date(value);
  if (!/(Z|[+-]\d{2}:?\d{2})$/.test(value) || isNaN(d.getTime())) {
    throw new Error(`${option} : date-heure ISO 8601 avec fuseau attendue`);
  }
  return d.toISOString();
}

function ssl(url: URL, env: Env): PoolConfig["ssl"] {
  const path = env.SHADOW_SOURCE_POSTGRES_CA_PATH;
  if (path) {
    const ca = readFileSync(path, "utf8").trim();
    if (!ca) throw new Error("SHADOW_SOURCE_POSTGRES_CA_PATH points to an empty file");
    return { ca, rejectUnauthorized: true };
  }
  const mode = url.searchParams.get("sslmode");
  if (mode && mode !== "disable") return true;
  if (env.APP_POSTGRES_INSECURE === "true" && !isHardenedEnv(env)) return false;
  throw new Error("Base source : TLS requis (SHADOW_SOURCE_POSTGRES_CA_PATH ou sslmode)");
}

/** Base de référence (prod) : lecture seule, TLS vérifié. */
export function shadowSourcePoolConfig(env: Env = process.env): PoolConfig {
  const dsn = env.SHADOW_SOURCE_POSTGRES_URL;
  if (!dsn) throw new Error("SHADOW_SOURCE_POSTGRES_URL manquant");
  const url = new URL(dsn);
  return {
    host: stripIpv6Brackets(url.hostname),
    port: Number(url.port) || 5432,
    user: decodeURIComponent(url.username),
    password: decodeURIComponent(url.password),
    database: url.pathname.slice(1),
    ssl: ssl(url, env),
    max: 2,
    application_name: "rpc-shadow",
    options: "-c default_transaction_read_only=on -c TimeZone=UTC",
    statement_timeout: 120_000,
  };
}

export function shadowSourcePool(env: Env = process.env): pg.Pool {
  return new pg.Pool(shadowSourcePoolConfig(env));
}
