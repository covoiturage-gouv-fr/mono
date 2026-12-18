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

type Queryable = Pick<pg.Pool, "query">;
type DbIdentity = { system_identifier: string | null; address: string; database: string };

async function identity(db: Queryable): Promise<DbIdentity> {
  const { rows: [base] } = await db.query<{ address: string; database: string }>(
    "SELECT coalesce(host(inet_server_addr()), 'socket') || ':' || coalesce(inet_server_port(), 0) AS address, current_database() AS database",
  );
  try {
    const { rows: [control] } = await db.query<{ system_identifier: string }>(
      "SELECT system_identifier::text AS system_identifier FROM pg_control_system()",
    );
    return { ...base, system_identifier: control.system_identifier };
  } catch (e) {
    // pg_control_system() réservé aux rôles privilégiés : repli sur l'adresse du serveur
    if ((e as { code?: string }).code !== "42501") throw e;
    return { ...base, system_identifier: null };
  }
}

/** Le rejeu écrirait dans la base de référence : refus si source et cible sont la même base. */
export async function assertDistinctDatabases(source: Queryable, target: Queryable): Promise<void> {
  const [a, b] = await Promise.all([identity(source), identity(target)]);
  const sameInstance = a.system_identifier && b.system_identifier
    ? a.system_identifier === b.system_identifier
    : a.address === b.address;
  if (sameInstance && a.database === b.database) {
    throw new Error("Base source et base shadow : même base, rejeu refusé");
  }
}
