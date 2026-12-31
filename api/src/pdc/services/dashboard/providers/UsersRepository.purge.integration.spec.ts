import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import sql from "#/lib/pg/sql.ts";
import { PersonalDataProvider } from "#/pdc/providers/personal-data/PersonalDataProvider.ts";
import { type DbContext, insertUser, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import { UserScopeRepository } from "#/pdc/services/auth/providers/UserScopeRepository.ts";
import { UsersRepository } from "./UsersRepository.ts";

describe("auth.users deletion_warned_at", () => {
  let db: DbContext;
  const { before, after } = makeDbBeforeAfter();
  beforeAll(async () => {
    db = await before();
  });
  afterAll(async () => {
    await after(db);
  });

  it("column exists and is nullable", async () => {
    const { rows } = await db.connection.getClient().query<{ is_nullable: string }>(sql`
      SELECT is_nullable FROM information_schema.columns
      WHERE table_schema = 'auth' AND table_name = 'users'
        AND column_name = 'deletion_warned_at'`);
    assert.deepStrictEqual(rows.length, 1);
    assert.deepStrictEqual(rows[0].is_nullable, "YES");
  });
});

describe("UsersRepository purge selection", () => {
  let db: DbContext;
  let repository: UsersRepository;
  const { before, after } = makeDbBeforeAfter();

  beforeAll(async () => {
    db = await before();
    repository = new UsersRepository(db.connection, new UserScopeRepository(db.connection), new PersonalDataProvider());
    // A: à avertir (operator, inactif 13 mois, jamais averti)
    await insertUser(db.connection, {
      email: "warn@purge.test",
      firstname: "A",
      lastname: "A",
      role: "operator.user",
      columns: { last_login_at: sql`now() - '13 months'::interval` },
    });
    // B: registry exclu (inactif mais registry.admin)
    await insertUser(db.connection, {
      email: "registry@purge.test",
      firstname: "B",
      lastname: "B",
      role: "registry.admin",
      columns: { last_login_at: sql`now() - '13 months'::interval` },
    });
    // C: récent, non éligible
    await insertUser(db.connection, {
      email: "recent@purge.test",
      firstname: "C",
      lastname: "C",
      role: "territory.user",
      columns: { last_login_at: sql`now() - '1 month'::interval` },
    });
    // D: à supprimer (averti il y a 8 jours, pas reconnecté)
    await insertUser(db.connection, {
      email: "delete@purge.test",
      firstname: "D",
      lastname: "D",
      role: "operator.user",
      columns: {
        last_login_at: sql`now() - '13 months'::interval`,
        deletion_warned_at: sql`now() - '8 days'::interval`,
      },
    });
    // E: averti il y a 8 jours MAIS reconnecté depuis (last_login > warned) → survit
    await insertUser(db.connection, {
      email: "reconnected@purge.test",
      firstname: "E",
      lastname: "E",
      role: "operator.user",
      columns: { last_login_at: sql`now() - '1 hour'::interval`, deletion_warned_at: sql`now() - '8 days'::interval` },
    });
    // F: registry averti il y a 8 jours, pas reconnecté → JAMAIS supprimé (exclusion registry sur la requête destructive)
    await insertUser(db.connection, {
      email: "registry-delete@purge.test",
      firstname: "F",
      lastname: "F",
      role: "registry.admin",
      columns: {
        last_login_at: sql`now() - '13 months'::interval`,
        deletion_warned_at: sql`now() - '8 days'::interval`,
      },
    });
  });
  afterAll(async () => {
    await after(db);
  });

  it("findUsersToWarn: inactifs non-registry jamais avertis", async () => {
    const rows = await repository.findUsersToWarn("12 months");
    const emails = rows.map((r) => r.email);
    assert.deepStrictEqual(emails.includes("warn@purge.test"), true);
    assert.deepStrictEqual(emails.includes("registry@purge.test"), false);
    assert.deepStrictEqual(emails.includes("recent@purge.test"), false);
    assert.deepStrictEqual(emails.includes("delete@purge.test"), false); // déjà averti (warned_at non null)
  });

  it("markUserWarned: pose deletion_warned_at", async () => {
    const { rows: [{ _id }] } = await db.connection.getClient().query<{ _id: number }>(sql`
      SELECT user_id AS _id FROM auth.user_personal_data WHERE email_index = 'warn@purge.test'`);
    await repository.markUserWarned(_id);
    const { rows } = await db.connection.getClient().query<{ deletion_warned_at: string | null }>(sql`
      SELECT deletion_warned_at FROM auth.users WHERE _id = ${_id}`);
    assert.deepStrictEqual(rows[0].deletion_warned_at !== null, true);
  });

  it("findUsersToDelete: avertis > grace et non reconnectés, hors registry", async () => {
    const rows = await repository.findUsersToDelete("7 days");
    const ids = new Set(rows.map((r) => r._id));
    const { rows: [{ _id: delId }] } = await db.connection.getClient().query<{ _id: number }>(sql`
      SELECT user_id AS _id FROM auth.user_personal_data WHERE email_index = 'delete@purge.test'`);
    const { rows: [{ _id: recoId }] } = await db.connection.getClient().query<{ _id: number }>(sql`
      SELECT user_id AS _id FROM auth.user_personal_data WHERE email_index = 'reconnected@purge.test'`);
    const { rows: [{ _id: registryId }] } = await db.connection.getClient().query<{ _id: number }>(sql`
      SELECT user_id AS _id FROM auth.user_personal_data WHERE email_index = 'registry-delete@purge.test'`);
    assert.deepStrictEqual(ids.has(delId), true);
    assert.deepStrictEqual(ids.has(recoId), false); // reconnecté depuis l'avertissement
    assert.deepStrictEqual(ids.has(registryId), false); // registry exclu même averti et non reconnecté
  });

  // Doit rester le dernier test du bloc : il supprime réellement des lignes.
  it("deleteInactiveUsers: supprime atomiquement les mêmes cibles et épargne reconnecté/registry", async () => {
    const removed = await repository.deleteInactiveUsers("7 days");
    const removedIds = new Set(removed.map((r) => r._id));

    const { rows: remaining } = await db.connection.getClient().query<{ email: string }>(sql`
      SELECT email FROM auth.user_personal_data WHERE email_index IN ('delete@purge.test', 'reconnected@purge.test', 'registry-delete@purge.test')`);
    const remainingEmails = remaining.map((r) => r.email);

    assert.deepStrictEqual(removed.length, 1); // seul delete@purge.test est éligible
    assert.deepStrictEqual(remainingEmails.includes("delete@purge.test"), false); // effectivement supprimé
    assert.deepStrictEqual(remainingEmails.includes("reconnected@purge.test"), true); // reconnecté épargné
    assert.deepStrictEqual(remainingEmails.includes("registry-delete@purge.test"), true); // registry épargné
    assert.deepStrictEqual(removedIds.size, 1);
  });
});
