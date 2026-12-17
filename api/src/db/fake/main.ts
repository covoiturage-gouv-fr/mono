import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import { args } from "#/lib/cli/index.ts";
import { env, env_or_default, env_or_fail } from "#/lib/env/index.ts";
import { type DexGrpcClient, getDexClient } from "#/pdc/services/auth/dex/getDexClient.ts";
import { parseReferenceDate } from "../synthetic/profile.ts";
import { parseFakeArgs } from "./args.ts";
import { FakeGenerator } from "./FakeGenerator.ts";
import { assertFakeAllowed, assertHostAllowed } from "./guard.ts";
import { buildFakeProfile } from "./scales.ts";

// main.ts [--seed <s>] [--scale small|medium|large] [--date YYYY-MM-DD] [--reset] [--dex] [--allow-host <h>]
const options = parseFakeArgs(args());
const pgUrl = env_or_fail("APP_POSTGRES_URL");
assertFakeAllowed({ appEnv: env("APP_ENV"), nodeEnv: env("NODE_ENV"), pgUrl, allowHosts: options.allowHosts });

let dex: DexGrpcClient | null = null;
if (options.dex) {
  const hostname = env_or_default("DEX_GRPC_HOST", "localhost");
  assertHostAllowed(hostname, options.allowHosts, "Hôte Dex");
  // Dex local : gRPC sans TLS
  dex = await getDexClient({ hostname, port: Number(env_or_default("DEX_GRPC_PORT", "5557")) });
}

const referenceDate = parseReferenceDate(options.date);
const profile = buildFakeProfile(options.seed, options.scale, options.date);
const connection = new PostgresConnection(pgUrl);
await connection.up();
try {
  const generator = new FakeGenerator(connection, profile, referenceDate, dex);
  const reset = options.reset ? await generator.reset() : null;
  const report = await generator.generate();
  console.log(JSON.stringify(
    {
      seed: options.seed,
      scale: options.scale,
      referenceDate: options.date,
      reset,
      ...report,
      users: profile.users.map(({ email, role }) => ({ email, role })),
    },
    null,
    2,
  ));
  if (!dex) console.log("Clés d'API non créées : relancer avec --dex et la stack Dex locale");
} finally {
  dex?.close();
  await connection.down();
}
