import { env_or_fail } from "#/lib/env/index.ts";
import { Migrator } from "./migrator/index.ts";

/**
 * Seed command.
 *
 * Run all SQL migrations from the `migrations` directory.
 * Seed test data from `src/db/seeds` directory.
 */
const migrator = new Migrator(env_or_fail("APP_POSTGRES_URL"), false);
await migrator.up();
await migrator.migrate({ skip: false });
await migrator.seed();
await migrator.down();
