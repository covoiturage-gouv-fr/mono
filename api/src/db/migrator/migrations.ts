import { pgConnectionConfig } from "#/ilos/connection-postgres/pgConnectionConfig.ts";
import { env_or_false } from "#/lib/env/index.ts";
import { readTextFile } from "#/lib/file/index.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import { extname, join } from "#/lib/path/index.ts";
import { readdir } from "node:fs/promises";
import pg from "pg";

const log = taggedLogger("[migrator]", { maxLength: 512 });

export const BASELINE = "/20261209100001-baseline";
export const LEGACY_LAST = "/20261209100000-create-territory-search";
// Clé du verrou consultatif : un seul migrateur à la fois sur une base.
export const MIGRATION_LOCK_KEY = 4_627_163_201;

type MigrationClient = Pick<pg.Client, "connect" | "end" | "query">;
const newClient = (config: pg.ClientConfig): MigrationClient => new pg.Client(config);

// Base antérieure à la baseline : elle est marquée jouée, pas rejouée.
export function planMigrations(possible: Iterable<string>, done: Set<string>) {
  const markBaseline = !done.has(BASELINE) && done.has(LEGACY_LAST);
  if (!done.has(BASELINE) && !markBaseline && [...done].some((name) => name.startsWith("/"))) {
    throw new Error(`base à un état antérieur à ${LEGACY_LAST} : jouer d'abord les migrations historiques`);
  }
  const applied = markBaseline ? new Set([...done, BASELINE]) : done;
  return { markBaseline, todo: [...new Set(possible).difference(applied)].sort() };
}

export async function migrateSQL(
  connectionString: string,
  path: string,
  verbose = true,
  createClient: (config: pg.ClientConfig) => MigrationClient = newClient,
) {
  if (env_or_false("SKIP_SQL_MIGRATIONS")) {
    log.warn("skipping sql migrations");
    return;
  }

  const config = pgConnectionConfig(connectionString);
  const client = createClient(config);
  await client.connect();

  try {
    await client.query("SELECT pg_advisory_lock($1)", [MIGRATION_LOCK_KEY]);
    await createMigrationTable(client);

    const possible = await getPossibleMigrationsFilePath(path);
    const { markBaseline, todo } = planMigrations(possible.keys(), await getDoneMigrations(client));
    if (markBaseline) {
      verbose && log.info("mark baseline as run", { name: BASELINE });
      await client.query("INSERT INTO public.migrations (name, run_on) VALUES ($1, NOW())", [BASELINE]);
    }

    for (const td of todo) {
      const filepath = possible.get(td);
      if (!filepath) {
        continue;
      }

      const statements: string = await readTextFile(filepath);

      // Connexion dédiée : une migration peut modifier la session (search_path…) et polluer les suivantes.
      const migClient = createClient(config);
      await migClient.connect();

      try {
        verbose && log.info("migrate", { file: td });
        await migClient.query("BEGIN");
        await migClient.query(statements);
        await migClient.query("INSERT INTO public.migrations (name, run_on) VALUES ($1, NOW())", [td]);
        await migClient.query("COMMIT");
      } catch (e) {
        log.error("migration failed", { file: td, error: errorCode(e), message: errorMessage(e) });
        throw e;
      } finally {
        await migClient.end();
      }
    }
  } catch (e) {
    log.error("migrate sql failed", { error: errorCode(e), message: errorMessage(e) });
    throw e;
  } finally {
    await client.query("SELECT pg_advisory_unlock($1)", [MIGRATION_LOCK_KEY]).catch(() => {});
    await client.end();
  }
}

function errorMessage(e: unknown): string {
  return e instanceof Error ? e.message : "An unknown error occurred";
}

async function getPossibleMigrationsFilePath(path: string): Promise<Map<string, string>> {
  const p = path.replace("file:", "");
  const files = await readdir(p);

  return new Map(
    files
      .filter((f: string) => extname(f) === ".sql")
      .map((f: string) => [`/${f.substring(0, f.length - 4)}`, join(p, f)]),
  );
}

async function createMigrationTable(client: MigrationClient) {
  await client.query(`
    CREATE TABLE IF NOT EXISTS migrations
    (id serial PRIMARY KEY, name varchar NOT NULL, run_on TIMESTAMP NOT NULL)
  `);
}

async function getDoneMigrations(client: MigrationClient): Promise<Set<string>> {
  const result = await client.query<{ name: string }>("SELECT name FROM migrations");
  return new Set(result.rows.map((r) => r.name));
}
