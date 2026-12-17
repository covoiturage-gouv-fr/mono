import type { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import { env_or_fail, env_or_false } from "../../../lib/env/index.ts";
import { logger } from "../../../lib/logger/index.ts";
import { Migrator } from "#/db/migrator/index.ts";

interface Config {
  connectionString: string;
}

/**
 * Create and clean up a test database before and after tests.
 *
 * `connectionString` overrides the default APP_POSTGRES_URL environment variable.
 *
 * @example
 * const { before, after } = makeDbBeforeAfter();
 * let db: DbContext;
 * beforeAll(async () => { db = await before(); });
 * afterAll(async () => { await after(db); });
 */
export interface DbContext {
  db: Migrator;
  connection: PostgresConnection;
}

export interface DbBeforeAfter {
  before(): Promise<DbContext>;
  after(cfg: DbContext): Promise<void>;
}

export function makeDbBeforeAfter(cfg?: Config): DbBeforeAfter {
  return {
    before: async (): Promise<DbContext> => {
      const connectionString = cfg?.connectionString || env_or_fail("APP_POSTGRES_URL");
      const mig = new Migrator(connectionString);
      await mig.create();
      await mig.migrate({ verbose: false });
      await mig.seed();

      return { db: mig, connection: mig.testConn };
    },
    after: async (ctx: DbContext): Promise<void> => {
      // Test databases can be kept for inspection by setting the env var
      // APP_POSTGRES_KEEP_TEST_DATABASES to 'true'
      // use `just drop_test_databases` in your shell to clear them.
      if (env_or_false("APP_POSTGRES_KEEP_TEST_DATABASES")) {
        logger.info(
          `[db-macro] Keeping the test database: ${
            ctx?.db?.dbName || "undefined"
          } run 'just drop_test_databases to clear'`,
        );
      } else {
        await ctx.db.drop();
      }

      ctx && ctx.db && await ctx.db.down();
    },
  };
}
