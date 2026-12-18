import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { env_or_fail } from "#/lib/env/index.ts";
import sql from "#/lib/pg/sql.ts";
import { basePath, join } from "#/lib/path/index.ts";
import { BASELINE, LEGACY_LAST, migrateSQL } from "./migrations.ts";
import { Migrator } from "./Migrator.ts";

const AUTH = "/20261209110000-create-auth-credentials";
const NAME_UNIQUE = "/20261217100000-migrations-name-unique";
const OPERATOR = "/20261218100000-drop-operator-legacy-columns";
const PROCONNECT_SUB = "/20261218150000-auth-users-proconnect-sub";
const CARPOOLS_IDX = "/20261218160000-carpools-operator-id-start-datetime-idx";

describe("migrations: baseline", () => {
  const mig = new Migrator(env_or_fail("APP_POSTGRES_URL"));
  const query = async <T extends Record<string, unknown>>(q: ReturnType<typeof sql>) =>
    (await mig.testConn.getClient().query<T>(q)).rows;
  const tracked = async () =>
    (await query<{ name: string }>(sql`SELECT name FROM public.migrations ORDER BY id`)).map((r) => r.name);

  before(async () => {
    await mig.create();
    await mig.up();
  });

  after(async () => {
    await mig.drop();
    await mig.down();
  });

  it("builds the full schema on an empty database", async () => {
    await mig.migrate({ verbose: false });

    assert.deepEqual(await tracked(), [BASELINE, AUTH, NAME_UNIQUE, OPERATOR, PROCONNECT_SUB, CARPOOLS_IDX]);
    const [{ views }] = await query<{ views: number }>(sql`
      SELECT count(*)::int AS views FROM information_schema.views WHERE table_schema = 'dlk_export'
    `);
    assert.equal(views, 15);
    assert.ok((await query(sql`SELECT to_regclass('auth.credentials') AS t`))[0].t);
    assert.ok((await query(sql`SELECT to_regclass('geo.territory_search') AS t`))[0].t);
  });

  it("drops operator.thumbnails and the legacy operator columns, also from dlk_export", async () => {
    assert.equal((await query(sql`SELECT to_regclass('operator.thumbnails') AS t`))[0].t, null);
    const columns = async (schema: string, table: string) =>
      (await query<{ column_name: string }>(sql`
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = ${schema} AND table_name = ${table}
        ORDER BY ordinal_position
      `)).map((r) => r.column_name);
    const legacy = ["company", "address", "bank", "contacts"];
    assert.deepEqual((await columns("operator", "operators")).filter((c) => legacy.includes(c)), []);
    assert.deepEqual(await columns("dlk_export", "operator_operators"), [
      "_id",
      "created_at",
      "updated_at",
      "deleted_at",
      "name",
      "legal_name",
      "siret",
      "cgu_accepted_at",
      "cgu_accepted_by",
      "uuid",
      "support",
    ]);
  });

  it("marks the baseline on a legacy database and runs the later migrations once", async () => {
    // état legacy simulé : schéma de la prod, suivi historique, auth-credentials pas encore jouée
    await mig.testConn.getClient().query(sql`DROP TABLE auth.credentials`);
    await mig.testConn.getClient().query(sql`TRUNCATE public.migrations`);
    await mig.testConn.getClient().query(sql`
      INSERT INTO public.migrations (name, run_on)
      SELECT unnest(${["/20190101100100-application", "flash:20250120_data.pgsql", LEGACY_LAST]}::varchar[]), NOW()
    `);

    await mig.migrate({ verbose: false });
    await mig.migrate({ verbose: false });

    assert.deepEqual(await tracked(), [
      "/20190101100100-application",
      "flash:20250120_data.pgsql",
      LEGACY_LAST,
      BASELINE,
      AUTH,
      NAME_UNIQUE,
      OPERATOR,
      PROCONNECT_SUB,
      CARPOOLS_IDX,
    ]);
    assert.ok((await query(sql`SELECT to_regclass('auth.credentials') AS t`))[0].t);
  });
});

describe("migrations: concurrency", () => {
  const mig = new Migrator(env_or_fail("APP_POSTGRES_URL"));
  const query = async <T extends Record<string, unknown>>(q: ReturnType<typeof sql>) =>
    (await mig.testConn.getClient().query<T>(q)).rows;

  before(async () => {
    await mig.create();
    await mig.up();
  });

  after(async () => {
    await mig.drop();
    await mig.down();
  });

  it("runs each migration once when two migrators start together", async () => {
    const path = join(basePath(), "db", "migrations");
    const results = await Promise.allSettled([
      migrateSQL(mig.currentConnectionString, path, false),
      migrateSQL(mig.currentConnectionString, path, false),
    ]);

    assert.deepEqual(results.map((r) => r.status), ["fulfilled", "fulfilled"]);
    assert.deepEqual(
      (await query<{ name: string }>(sql`SELECT name FROM public.migrations ORDER BY id`)).map((r) => r.name),
      [BASELINE, AUTH, NAME_UNIQUE, OPERATOR, PROCONNECT_SUB, CARPOOLS_IDX],
    );
  });

  it("refuses a second row with the same migration name", async () => {
    await assert.rejects(
      mig.testConn.getClient().query(sql`INSERT INTO public.migrations (name, run_on) VALUES (${BASELINE}, NOW())`),
      { code: "23505" },
    );
  });
});
