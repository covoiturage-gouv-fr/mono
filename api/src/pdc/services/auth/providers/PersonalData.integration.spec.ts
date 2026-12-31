import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import { ConflictException } from "#/ilos/common/index.ts";
import { parseKeyring } from "#/lib/crypto/keyring.ts";
import sql from "#/lib/pg/sql.ts";
import { PersonalDataProvider } from "#/pdc/providers/personal-data/PersonalDataProvider.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import { ReencryptUsersCommand } from "#/pdc/services/auth/commands/ReencryptUsersCommand.ts";
import { UsersRepository } from "#/pdc/services/dashboard/providers/UsersRepository.ts";
import { UserPersonalDataRepository } from "./UserPersonalDataRepository.ts";
import { UserRepository } from "./UserRepository.ts";
import { UserScopeRepository } from "./UserScopeRepository.ts";

const K2 = randomBytes(32).toString("base64");
const K3 = randomBytes(32).toString("base64");
const provider = (keys: string, version: string) => new PersonalDataProvider(parseKeyring(keys, version));
const KEYS = `1:,2:${K2},3:${K3}`;

describe("données personnelles chiffrées", () => {
  let db: DbContext;
  const { before, after } = makeDbBeforeAfter();
  beforeAll(async () => {
    db = await before();
  });
  afterAll(async () => {
    await after(db);
  });

  const query = async <T extends Record<string, unknown>>(q: ReturnType<typeof sql>) =>
    (await db.connection.getClient().query<T>(q)).rows;
  const scopes = () => new UserScopeRepository(db.connection);
  const users = (p: PersonalDataProvider) => new UsersRepository(db.connection, scopes(), p);
  const auth = (p: PersonalDataProvider) => new UserRepository(db.connection, scopes(), p);
  const command = (p: PersonalDataProvider) =>
    new ReencryptUsersCommand(new UserPersonalDataRepository(db.connection, p));
  const versions = async () =>
    Object.fromEntries(
      (await query<{ key_version: number; n: number }>(sql`
        SELECT key_version, count(*)::int AS n FROM auth.user_personal_data GROUP BY 1
      `)).map((r) => [r.key_version, r.n]),
    );
  const create = (repo: UsersRepository, email: string, firstname = "Jean", lastname = "Dupont") =>
    repo.createUser({ firstname, lastname, email, role: "registry.admin", operator_id: null, territory_id: null });

  it("v1 : e-mail en clair, index normalisé, doublon refusé quelle que soit la casse", async () => {
    const p = provider(KEYS, "1");
    const repo = users(p);
    const { id } = await create(repo, "Clair@Example.fr");
    const [row] = await query<{ email: string; email_index: string; key_version: number }>(
      sql`SELECT email, email_index, key_version FROM auth.user_personal_data WHERE user_id = ${id}`,
    );
    assert.deepEqual(row, { email: "clair@example.fr", email_index: "clair@example.fr", key_version: 1 });
    const [legacy] = await query<{ email: string | null }>(sql`SELECT email FROM auth.users WHERE _id = ${id}`);
    assert.equal(legacy.email, null);
    await assert.rejects(() => create(repo, "CLAIR@example.fr"), ConflictException);
  });

  it("v2 : valeurs chiffrées en base, lues en clair, connexion et unicité intactes", async () => {
    const p = provider(KEYS, "2");
    const repo = users(p);
    const { id } = await create(repo, "chiffre@example.fr", "Éloïse", "Martin");
    const [row] = await query<{ email: string; firstname: string; email_index: string; key_version: number }>(
      sql`SELECT email, firstname, email_index, key_version FROM auth.user_personal_data WHERE user_id = ${id}`,
    );
    assert.equal(row.key_version, 2);
    assert.ok(![row.email, row.firstname, row.email_index].some((v) => /chiffre|loïse/.test(v)));
    const found = await auth(p).authenticateByEmail(" Chiffre@Example.FR ");
    assert.equal(found?._id, id);
    assert.equal(found?.email, "chiffre@example.fr");
    await assert.rejects(() => create(repo, "CHIFFRE@example.fr"), ConflictException);
    const list = await repo.getUsers({ id });
    assert.deepEqual([list.data[0].email, list.data[0].firstname, list.data[0].lastname], [
      "chiffre@example.fr",
      "Éloïse",
      "Martin",
    ]);
  });

  it("versions mélangées : connexion et unicité trouvent un compte v1 depuis un pod v2", async () => {
    const v1 = users(provider(KEYS, "1"));
    const { id } = await create(v1, "melange@example.fr");
    const v2 = provider(KEYS, "2");
    assert.equal((await auth(v2).authenticateByEmail("MELANGE@example.fr"))?._id, id);
    await assert.rejects(() => create(users(v2), "melange@example.fr"), ConflictException);
    await users(v2).updateUser({
      id,
      firstname: "Neuf",
      lastname: "Nom",
      email: "melange@example.fr",
      role: "registry.admin",
    });
    const [row] = await query<{ key_version: number }>(
      sql`SELECT key_version FROM auth.user_personal_data WHERE user_id = ${id}`,
    );
    assert.equal(row.key_version, 2);
  });

  it("créations concurrentes du même e-mail depuis deux versions de clé : une seule réussit", async () => {
    const results = await Promise.allSettled([
      create(users(provider(KEYS, "1")), "course-create@example.fr"),
      create(users(provider(KEYS, "2")), "Course-Create@example.fr"),
    ]);
    assert.deepEqual(results.map((r) => r.status).sort(), ["fulfilled", "rejected"]);
    const rejected = results.find((r) => r.status === "rejected") as PromiseRejectedResult;
    assert.ok(rejected.reason instanceof ConflictException);
  });

  it("modification : change l'e-mail, refuse celui d'un autre compte", async () => {
    const repo = users(provider(KEYS, "2"));
    const a = await create(repo, "modif-a@example.fr");
    await create(repo, "modif-b@example.fr");
    await assert.rejects(
      () =>
        repo.updateUser({
          id: a.id,
          firstname: "A",
          lastname: "A",
          email: "Modif-B@example.fr",
          role: "registry.admin",
        }),
      ConflictException,
    );
    await repo.updateUser({
      id: a.id,
      firstname: "A",
      lastname: "A",
      email: "modif-c@example.fr",
      role: "registry.admin",
    });
    assert.equal((await auth(provider(KEYS, "2")).authenticateByEmail("modif-c@example.fr"))?._id, a.id);
    assert.equal(await auth(provider(KEYS, "2")).authenticateByEmail("modif-a@example.fr"), null);
  });

  it("recherche : sous-chaîne littérale insensible à la casse sur nom, prénom, e-mail, avec pagination", async () => {
    const repo = users(provider(KEYS, "2"));
    await create(repo, "recherche1@example.fr", "Zoé", "Quérant");
    await create(repo, "recherche2@example.fr", "Zed", "100%");
    const byName = await repo.getUsers({ search: "QUÉR" });
    assert.deepEqual(byName.data.map((u) => u.lastname), ["Quérant"]);
    assert.equal((await repo.getUsers({ search: "100%" })).data.length, 1);
    assert.equal((await repo.getUsers({ search: "%" })).data.length, 1);
    const all = await repo.getUsers({ search: "recherche", limit: 1, page: 2 });
    assert.equal(all.meta.total, 2);
    assert.equal(all.meta.totalPages, 2);
    assert.equal(all.data.length, 1);
    assert.equal(all.data[0].email, "recherche2@example.fr");
  });

  it("compte effacé : liste, identifiants, avertissement de purge et connexion sans plantage", async () => {
    const p = provider(KEYS, "2");
    const { id } = await create(users(p), "efface@example.fr");
    await query(sql`DELETE FROM auth.user_personal_data WHERE user_id = ${id}`);
    await query(sql`UPDATE auth.users SET last_login_at = now() - interval '5 years' WHERE _id = ${id}`);
    const [row] = (await users(p).getUsers({ id })).data;
    assert.equal(row.email, "");
    assert.equal((await auth(p).findById(id))?._id, id);
    assert.ok(!(await users(p).findUsersToWarn("12 months")).some((u) => u._id === id));
    assert.equal(await auth(p).authenticateByEmail("efface@example.fr"), null);
  });

  describe("user:reencrypt", () => {
    it("v1 -> v2 -> v3 : tout est rechiffré, colonnes d'origine vidées, idempotent", async () => {
      const v1 = provider(KEYS, "1");
      const { id } = await create(users(v1), "rotation@example.fr", "Rot", "Ation");
      // Compte copié par le job seulement (déclencheur coupé) : colonnes d'origine sans ligne de données personnelles
      await query(sql`ALTER TABLE auth.users DISABLE TRIGGER users_sync_legacy_personal_data`);
      const legacy = await query<{ _id: number }>(sql`
        INSERT INTO auth.users (email, firstname, lastname, role) VALUES ('ancien@example.fr', 'An', 'Cien', 'registry.admin') RETURNING _id
      `);
      await query(sql`ALTER TABLE auth.users ENABLE TRIGGER users_sync_legacy_personal_data`);
      // Édition d'un compte existant par un ancien pod : le déclencheur la reporte, rien n'est perdu
      await query(sql`UPDATE auth.users SET email = 'Garde@example.fr', firstname = 'G' WHERE _id = ${id}`);

      const v2 = provider(KEYS, "2");
      const out2 = await command(v2).call({ batch: "1", dryRun: false });
      assert.match(out2, /after_v2=/);
      assert.doesNotMatch(out2, /after_v1/);
      assert.equal((await versions())[1] ?? 0, 0);
      const cleared = await query<{ n: number }>(sql`
        SELECT count(*)::int AS n FROM auth.users WHERE email IS NOT NULL OR firstname IS NOT NULL OR lastname IS NOT NULL
      `);
      assert.equal(cleared[0].n, 0);
      assert.equal((await auth(v2).authenticateByEmail("ancien@example.fr"))?._id, legacy[0]._id);
      assert.equal((await auth(v2).authenticateByEmail("garde@example.fr"))?._id, id);
      assert.equal(await auth(v2).authenticateByEmail("rotation@example.fr"), null);
      assert.match(await command(v2).call({ batch: "500", dryRun: false }), /reencrypted=0/);

      const v3 = provider(KEYS, "3");
      await command(v3).call({ batch: "500", dryRun: false });
      assert.equal((await versions())[2] ?? 0, 0);
      assert.equal((await auth(v3).authenticateByEmail("Garde@Example.fr"))?._id, id);
      assert.deepEqual(
        (await users(v3).getUsers({ id })).data.map((u) => [u.email, u.firstname, u.lastname]),
        [["Garde@example.fr", "G", null]],
      );
    });

    it("édition d'un ancien pod après le vidage : la ligne repasse en v1, rien n'est vidé tant qu'elle n'est pas rechiffrée", async () => {
      const v2 = provider(KEYS, "3");
      const { id } = await create(users(v2), "tardif@example.fr", "Tar", "Dif");
      await command(v2).call({ batch: "500", dryRun: false });
      await query(sql`UPDATE auth.users SET email = 'tardif2@example.fr', firstname = 'T2' WHERE _id = ${id}`);
      const [row] = await query<{ key_version: number; email: string }>(
        sql`SELECT key_version, email FROM auth.user_personal_data WHERE user_id = ${id}`,
      );
      assert.deepEqual(row, { key_version: 1, email: "tardif2@example.fr" });
      await command(v2).call({ batch: "500", dryRun: false });
      const [after] = await query<{ key_version: number }>(
        sql`SELECT key_version FROM auth.user_personal_data WHERE user_id = ${id}`,
      );
      assert.equal(after.key_version, 3);
      assert.equal((await auth(v2).authenticateByEmail("tardif2@example.fr"))?._id, id);
      const [legacy] = await query<{ email: string | null }>(sql`SELECT email FROM auth.users WHERE _id = ${id}`);
      assert.equal(legacy.email, null);
    });

    it("le vidage attend le verrou d'une édition concurrente et ne la perd pas", async () => {
      const v2 = provider(KEYS, "3");
      const { id } = await create(users(v2), "course@example.fr", "Co", "Urse");
      await command(v2).call({ batch: "500", dryRun: false });
      const pool = db.connection.getClient();
      const old = await pool.connect();
      try {
        await old.query("BEGIN");
        await old.query(sql`UPDATE auth.users SET email = 'course2@example.fr', firstname = 'C2' WHERE _id = ${id}`);
        const pending = command(v2).call({ batch: "500", dryRun: false }).catch((e) => e);
        await new Promise((r) => setTimeout(r, 300));
        await old.query("COMMIT");
        await pending;
      } finally {
        old.release();
      }
      await command(v2).call({ batch: "500", dryRun: false });
      assert.equal((await auth(v2).authenticateByEmail("course2@example.fr"))?._id, id);
      assert.equal((await users(v2).getUsers({ id })).data[0].firstname, "C2");
    });

    it("refuse une version d'écriture inférieure aux versions stockées, sans rien modifier", async () => {
      const before = await versions();
      await assert.rejects(() => command(provider(KEYS, "1")).call({ batch: "500", dryRun: false }), /inférieure/);
      await assert.rejects(() => command(provider(KEYS, "2")).call({ batch: "500", dryRun: false }), /inférieure/);
      assert.deepEqual(await versions(), before);
    });

    it("ligne illisible : comptée, les autres traitées, sortie en erreur", async () => {
      const ok = await create(users(provider(KEYS, "1")), "lisible@example.fr");
      const bad = await create(users(provider(KEYS, "1")), "illisible@example.fr");
      await query(
        sql`UPDATE auth.user_personal_data SET key_version = 2, email = 'pas-chiffre' WHERE user_id = ${bad.id}`,
      );
      await assert.rejects(() => command(provider(KEYS, "3")).call({ batch: "500", dryRun: false }), /failed=[1-9]/);
      const rows = await query<{ user_id: number; key_version: number }>(
        sql`SELECT user_id, key_version FROM auth.user_personal_data WHERE user_id IN (${ok.id}, ${bad.id}) ORDER BY user_id`,
      );
      assert.deepEqual(rows.map((r) => r.key_version), [3, 2]);
      await query(sql`DELETE FROM auth.users WHERE _id = ${bad.id}`);
    });

    it("dry-run : n'écrit rien et ne touche pas last_login_at", async () => {
      const before = await versions();
      const [login] = await query<{ n: string }>(sql`SELECT max(last_login_at)::text AS n FROM auth.users`);
      await command(provider(KEYS, "3")).call({ batch: "500", dryRun: true });
      assert.deepEqual(await versions(), before);
      assert.equal(
        (await query<{ n: string }>(sql`SELECT max(last_login_at)::text AS n FROM auth.users`))[0].n,
        login.n,
      );
    });
  });
});
