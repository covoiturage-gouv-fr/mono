import { assertRedisCa } from "#/ilos/connection-redis/assertRedisCa.ts";
import { env, env_or_fail } from "#/lib/env/index.ts";
import { stripIpv6Brackets } from "#/lib/net/index.ts";
import { readFileSync } from "node:fs";
import { URL } from "node:url";

function unnestRedisConnectionString(connectionString: string): {
  host?: string;
  port?: number;
  username?: string;
  password?: string;
  db?: number;
} {
  const connectionURL = new URL(connectionString);
  return {
    host: stripIpv6Brackets(connectionURL.hostname),
    port: parseInt(connectionURL.port, 10) || 6379,
    username: connectionURL.username || undefined,
    password: connectionURL.password || undefined,
    db: parseInt(connectionURL.pathname.replace(/\//g, ""), 10) || 0,
  };
}

function tlsSetup(key: string, baseEnvKey: string): { [k: string]: string } {
  const asVarEnvName = baseEnvKey;
  const asPathEnvName = `${baseEnvKey}_PATH`;

  let cert: string;
  if (env(asVarEnvName)) {
    cert = env_or_fail(asVarEnvName).replace(/\\n/g, "\n");
  } else if (env(asPathEnvName)) {
    cert = readFileSync(env_or_fail(asPathEnvName), "utf-8");
  } else {
    return {};
  }
  return { [key]: cert };
}

const redisTls = {
  ...tlsSetup("ca", "APP_REDIS_CA"),
  ...tlsSetup("cert", "APP_REDIS_CERT"),
  ...tlsSetup("key", "APP_REDIS_KEY"),
};

assertRedisCa(env_or_fail("APP_REDIS_URL"), redisTls.ca);

export const redis = {
  ...(Object.keys(redisTls).length ? { tls: redisTls } : {}),
  ...unnestRedisConnectionString(env_or_fail("APP_REDIS_URL")),
};

export const postgres = {
  connectionString: env_or_fail("APP_POSTGRES_URL"),
};
