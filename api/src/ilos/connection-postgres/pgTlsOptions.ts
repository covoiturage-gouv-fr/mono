import type { ClientOptions } from "dep:postgres";
import { env_or_default, env_or_false } from "../../lib/env/index.ts";
import { taggedLogger } from "../../lib/logger/tagged.ts";
import { stripIpv6Brackets } from "../../lib/net/index.ts";

const log = taggedLogger("[pg]");

// NODE_ENV et APP_ENV sont tous deux contrôlés : un désaccord ne doit pas ouvrir la voie.
const HARDENED_ENVS = ["production", "demo"];

function isProduction(): boolean {
  return [env_or_default("NODE_ENV", "local"), env_or_default("APP_ENV", "local")]
    .some((e) => HARDENED_ENVS.includes(e));
}

let insecureWarned = false;

export function isPostgresInsecure(): boolean {
  if (!env_or_false("APP_POSTGRES_INSECURE")) return false;
  if (isProduction() && !insecureWarned) {
    insecureWarned = true;
    log.warn("APP_POSTGRES_INSECURE forbidden in production, will be refused after the TLS switch");
  }
  return true;
}

export function postgresCa(): string {
  const pem = env_or_default("APP_POSTGRES_CA", "");
  const path = env_or_default("APP_POSTGRES_CA_PATH", "");
  const ca = (pem || (path && Deno.readTextFileSync(path).trim()) || "").replace(/\\n/g, "\n");
  if (!pem && path && !ca) throw new Error("APP_POSTGRES_CA_PATH points to an empty file");
  return ca;
}

function tlsFor(ca: string, insecure: boolean, sslmode: string | null): ClientOptions["tls"] {
  if (ca.length) return { enabled: true, enforce: true, caCertificates: [ca] };
  if (insecure) return { enabled: true, enforce: false, caCertificates: [] };
  // Migrateur : sslmode sans CA, vérifié via les racines système et DENO_CERT.
  if (sslmode !== null && sslmode !== "disable") return { enabled: true, enforce: true, caCertificates: [] };
  throw new Error("APP_POSTGRES_CA or APP_POSTGRES_INSECURE must be set");
}

/**
 * Connection options (host, credentials, TLS) from the DSN and APP_POSTGRES_CA.
 * With a CA, verification is always full (CA + hostname/IP) whatever the DSN `sslmode`.
 */
export function pgTlsOptions(dsn: string): Pick<
  ClientOptions,
  "hostname" | "port" | "user" | "password" | "database" | "tls"
> {
  const { hostname, username, password, pathname, searchParams, port } = new URL(dsn);

  return {
    hostname: stripIpv6Brackets(hostname),
    port: Number(port) || 5432,
    user: decodeURIComponent(username),
    password: decodeURIComponent(password),
    database: pathname.slice(1),
    tls: tlsFor(postgresCa(), isPostgresInsecure(), searchParams.get("sslmode")),
  };
}
