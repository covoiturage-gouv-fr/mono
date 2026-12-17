import { stripIpv6Brackets } from "#/lib/net/index.ts";
import { assertDataEnv, FAKE_ENVS } from "../envGuard.ts";

// `postgres`, `dex` : noms des services de la stack compose locale
const LOCAL_HOSTS = ["localhost", "127.0.0.1", "::1", "postgres", "dex"];

export interface FakeGuardParams {
  appEnv: string | undefined;
  nodeEnv?: string | undefined;
  pgUrl: string;
  // hôtes non locaux acceptés explicitement (--allow-host)
  allowHosts: readonly string[];
}

export function hostOf(url: string): string {
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    throw new Error("URL de base de données illisible");
  }
  return stripIpv6Brackets(parsed.hostname).toLowerCase();
}

export function assertHostAllowed(host: string, allowHosts: readonly string[], what: string): void {
  const h = host.toLowerCase();
  if (LOCAL_HOSTS.includes(h) || allowHosts.map((a) => a.toLowerCase()).includes(h)) return;
  throw new Error(`${what} '${host}' n'est pas local : relancer avec --allow-host ${host} pour confirmer`);
}

export function assertFakeAllowed({ appEnv, nodeEnv, pgUrl, allowHosts }: FakeGuardParams): void {
  assertDataEnv({ appEnv, nodeEnv }, FAKE_ENVS);
  assertHostAllowed(hostOf(pgUrl), allowHosts, "Hôte PostgreSQL");
}
