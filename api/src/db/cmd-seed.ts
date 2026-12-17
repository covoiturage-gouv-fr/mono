import { env, env_or_fail } from "#/lib/env/index.ts";
import { assertDataEnv, SEED_ENVS } from "./envGuard.ts";
import { Migrator } from "./migrator/index.ts";

/**
 * Seed command.
 *
 * Run all SQL migrations from the `migrations` directory.
 * Seed test data from `src/db/seeds` directory.
 */
assertDataEnv({ appEnv: env("APP_ENV"), nodeEnv: env("NODE_ENV") }, SEED_ENVS);

const migrator = new Migrator(env_or_fail("APP_POSTGRES_URL"), false);
await migrator.up();
await migrator.migrate({ skip: false });
await migrator.seed();
await migrator.down();
