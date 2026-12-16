import { readFileSync } from "node:fs";
import type { PoolConfig } from "dep:pg";
import { env_or_default, env_or_false } from "../../lib/env/index.ts";
import { stripIpv6Brackets } from "../../lib/net/index.ts";

// NODE_ENV et APP_ENV sont tous deux contrôlés : un désaccord ne doit pas ouvrir la voie.
const HARDENED_ENVS = ["production", "demo"];

function isProduction(): boolean {
  return [env_or_default("NODE_ENV", "local"), env_or_default("APP_ENV", "local")]
    .some((e) => HARDENED_ENVS.includes(e));
}

export function isPostgresInsecure(): boolean {
  if (!env_or_false("APP_POSTGRES_INSECURE")) return false;
  if (isProduction()) throw new Error("APP_POSTGRES_INSECURE is forbidden in production");
  return true;
}

export function postgresCa(): string {
  const pem = env_or_default("APP_POSTGRES_CA", "");
  const path = env_or_default("APP_POSTGRES_CA_PATH", "");
  const ca = (pem || (path && readFileSync(path, "utf8").trim()) || "").replace(/\\n/g, "\n");
  if (!pem && path && !ca) throw new Error("APP_POSTGRES_CA_PATH points to an empty file");
  return ca;
}

// https://www.postgresql.org/docs/current/libpq-ssl.html
function sslRequested(url: URL): boolean {
  const mode = url.searchParams.get("sslmode");
  return mode !== null && mode !== "disable";
}

/**
 * Host, credentials and `ssl` from the DSN, without the DSN itself.
 * With APP_POSTGRES_CA the server certificate (and its IP/hostname) is always verified.
 */
export function pgConnectionConfig(dsn: string): PoolConfig {
  const url = new URL(dsn);
  const ca = postgresCa();
  const insecure = isPostgresInsecure();
  if (!ca.length && !insecure && !sslRequested(url)) {
    throw new Error("APP_POSTGRES_CA or APP_POSTGRES_INSECURE must be set");
  }
  const ssl = insecure
    ? (sslRequested(url) ? { rejectUnauthorized: false } : false)
    : ca.length
    ? { ca, rejectUnauthorized: true }
    : sslRequested(url);

  return {
    host: stripIpv6Brackets(url.hostname),
    port: Number(url.port) || 5432,
    user: decodeURIComponent(url.username),
    password: decodeURIComponent(url.password),
    database: url.pathname.slice(1),
    ssl,
  };
}
