import assert from "node:assert/strict";
import { after, afterEach, before, beforeEach, describe, it } from "node:test";
import { env_or_fail } from "#/lib/env/index.ts";
import sql from "#/lib/pg/sql.ts";
import { basePath, join } from "#/lib/path/index.ts";
import { cp, mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { BASELINE, LEGACY_LAST, migrateSQL } from "./migrations.ts";
import { Migrator } from "./Migrator.ts";

const AUTH = "/20261209110000-create-auth-credentials";
const NAME_UNIQUE = "/20261217100000-migrations-name-unique";
const OPERATOR = "/20261218100000-drop-operator-legacy-columns";
const PROCONNECT_SUB = "/20261218150000-auth-users-proconnect-sub";
const CARPOOLS_IDX = "/20261218160000-carpools-operator-id-start-datetime-idx";
const PERSONAL_DATA = "/20261222100000-auth-user-personal-data";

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

    assert.deepEqual(await tracked(), [
      BASELINE,
      AUTH,
      NAME_UNIQUE,
      OPERATOR,
      PROCONNECT_SUB,
      CARPOOLS_IDX,
      PERSONAL_DATA,
    ]);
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
    await mig.testConn.getClient().query(sql`DROP TRIGGER users_sync_legacy_personal_data ON auth.users`);
    await mig.testConn.getClient().query(sql`DROP FUNCTION auth.sync_legacy_personal_data()`);
    await mig.testConn.getClient().query(sql`DROP TABLE auth.user_personal_data`);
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
      PERSONAL_DATA,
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
      [BASELINE, AUTH, NAME_UNIQUE, OPERATOR, PROCONNECT_SUB, CARPOOLS_IDX, PERSONAL_DATA],
    );
  });

  it("refuses a second row with the same migration name", async () => {
    await assert.rejects(
      mig.testConn.getClient().query(sql`INSERT INTO public.migrations (name, run_on) VALUES (${BASELINE}, NOW())`),
      { code: "23505" },
    );
  });
});

describe("migrations: auth.user_personal_data", () => {
  const mig = new Migrator(env_or_fail("APP_POSTGRES_URL"));
  const all = join(basePath(), "db", "migrations");
  let before: string;
  const query = async <T extends Record<string, unknown>>(q: ReturnType<typeof sql>) =>
    (await mig.testConn.getClient().query<T>(q)).rows;

  // Migrations antérieures seulement, puis la migration testée sur les données posées entre les deux.
  const migrateBefore = async () => {
    for (const f of (await readdir(all)).filter((f) => !f.startsWith(PERSONAL_DATA.slice(1)))) {
      await cp(join(all, f), join(before, f));
    }
    await mig.migrate({ path: before, verbose: false });
  };

  beforeEach(async () => {
    before = await mkdtemp(join(tmpdir(), "mig-pd-"));
    await mig.create();
    await mig.up();
    await migrateBefore();
  });

  afterEach(async () => {
    await rm(before, { recursive: true });
    await mig.drop();
    await mig.down();
  });

  const addUser = (email: string, firstname: string | null = "A", lastname: string | null = "B") =>
    mig.testConn.getClient().query(sql`
      INSERT INTO auth.users (email, firstname, lastname, role) VALUES (${email}, ${firstname}, ${lastname}, 'registry.admin')
    `);

  it("copie les comptes en version 1 avec l'index normalisé et rend email nullable", async () => {
    await addUser(" Jean@Example.FR ", "Jean", null);
    await mig.migrate({ verbose: false });

    const rows = await query<Record<string, unknown>>(sql`
      SELECT key_version, email, email_index, firstname, lastname FROM auth.user_personal_data
    `);
    assert.deepEqual(rows, [{
      key_version: 1,
      email: " Jean@Example.FR ",
      email_index: "jean@example.fr",
      firstname: "Jean",
      lastname: null,
    }]);
    await query(sql`UPDATE auth.users SET email = NULL`);
  });

  it("échoue avec les identifiants seuls quand deux e-mails se confondent après normalisation", async () => {
    await addUser("dup@example.fr");
    await addUser("DUP@example.fr");
    await addUser("seul@example.fr");
    await assert.rejects(
      mig.migrate({ verbose: false }),
      (e: Error) => /1, 2/.test(e.message) && !/@/.test(e.message) && !/3/.test(e.message),
    );
    assert.equal((await query(sql`SELECT to_regclass('auth.user_personal_data') AS t`))[0].t, null);
  });

  it("supprime les données personnelles avec le compte", async () => {
    await addUser("a@example.fr");
    await mig.migrate({ verbose: false });
    await query(sql`DELETE FROM auth.users`);
    assert.equal((await query(sql`SELECT 1 FROM auth.user_personal_data`)).length, 0);
  });

  it("transition : le déclencheur reporte les écritures d'un ancien pod, pas le vidage ni le code courant", async () => {
    await mig.migrate({ verbose: false });
    const pd = () =>
      query<Record<string, unknown>>(
        sql`SELECT key_version, email, email_index, firstname FROM auth.user_personal_data`,
      );
    await addUser("Vieux@Example.fr", "V", "X");
    assert.deepEqual(await pd(), [{
      key_version: 1,
      email: "Vieux@Example.fr",
      email_index: "vieux@example.fr",
      firstname: "V",
    }]);
    await query(sql`UPDATE auth.users SET email = 'nouveau@example.fr', firstname = 'N'`);
    assert.deepEqual(await pd(), [{
      key_version: 1,
      email: "nouveau@example.fr",
      email_index: "nouveau@example.fr",
      firstname: "N",
    }]);
    await query(sql`UPDATE auth.user_personal_data SET key_version = 2, email = 'chiffre'`);
    await query(sql`UPDATE auth.users SET email = NULL, firstname = NULL, lastname = NULL`);
    await query(sql`UPDATE auth.users SET role = 'registry.user'`);
    await query(sql`INSERT INTO auth.users (role) VALUES ('registry.admin')`);
    assert.deepEqual((await pd()).map((r) => [r.key_version, r.email]), [[2, "chiffre"]]);
  });
});
