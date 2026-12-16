import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";

import sql from "#/lib/pg/sql.ts";
import { type DenoDbContext, makeDenoDbBeforeAfter } from "#/pdc/providers/test/dbMacro.ts";

import { UserRepository } from "./UserRepository.ts";
import { UserScopeRepository } from "./UserScopeRepository.ts";

describe("UserRepository.authenticateByEmail", () => {
  let db: DenoDbContext;
  let repository: UserRepository;
  let scopes: UserScopeRepository;
  const { before: dbBefore, after: dbAfter } = makeDenoDbBeforeAfter();
  let seq = 0;

  // Crée un territory_group rattaché à la company seed (dinum, _id=1).
  async function ensureTerritory(id: number): Promise<void> {
    await db.connection.query(sql`
      INSERT INTO territory.territory_group (_id, company_id, name)
      VALUES (${id}::int, 1::int, ${`Test territoire ${id}`}::varchar)
      ON CONFLICT DO NOTHING
    `);
  }

  // Crée un utilisateur nu (sans scope) avec un login_siren donné et renvoie {id, email}.
  async function createUser(loginSiren: string | null): Promise<{ id: number; email: string }> {
    const email = `auth-by-email-${++seq}@example.com`;
    const rows = await db.connection.query<{ _id: number }>(sql`
      INSERT INTO auth.users (email, firstname, lastname, role, login_siren)
      VALUES (${email}::varchar, 'U'::varchar, 'Auth'::varchar, 'territory.admin'::varchar, ${loginSiren}::varchar)
      RETURNING _id
    `);
    return { id: rows[0]._id, email };
  }

  before(async () => {
    db = await dbBefore();
    scopes = new UserScopeRepository(db.connection);
    repository = new UserRepository(db.connection, scopes);
  });

  after(async () => {
    await dbAfter(db);
  });

  it("returns login_siren and seeds the active scope from the default territory", async () => {
    const { id, email } = await createUser("123456789");
    await ensureTerritory(300);
    await ensureTerritory(301);
    await scopes.addTerritory(id, 300, true);
    await scopes.addTerritory(id, 301, false);

    const user = await repository.authenticateByEmail(email);

    assert.deepStrictEqual(user?.login_siren, "123456789");
    assert.deepStrictEqual(user?.territory_id, 300);
    assert.deepStrictEqual(user?.operator_id, null);
    assert.deepStrictEqual(user?.scopes.length, 2);
    // défaut en tête (is_default DESC)
    assert.deepStrictEqual(user?.scopes[0].territory_id, 300);
  });

  it("returns login_siret", async () => {
    const { id, email } = await createUser(null);
    await db.connection.query(sql`UPDATE auth.users SET login_siret = '12345678900012' WHERE _id = ${id}`);

    const user = await repository.authenticateByEmail(email);

    assert.deepStrictEqual(user?.login_siret, "12345678900012");
  });

  it("falls back to MIN(_id) scope when no default is flagged", async () => {
    const { id, email } = await createUser(null);
    await ensureTerritory(302);
    await ensureTerritory(303);
    await scopes.addTerritory(id, 302, false);
    await scopes.addTerritory(id, 303, false);

    const user = await repository.authenticateByEmail(email);

    assert.deepStrictEqual(user?.login_siren, null);
    assert.deepStrictEqual(user?.territory_id, 302); // MIN(_id) = premier inséré
    assert.deepStrictEqual(user?.scopes.length, 2);
  });

  // 9 registry.admin en production n'ont aucun périmètre : le login doit rester ouvert.
  it("authenticates a user without any scope", async () => {
    const { email } = await createUser(null);

    const user = await repository.authenticateByEmail(email);

    assert.deepStrictEqual(user?.territory_id, null);
    assert.deepStrictEqual(user?.operator_id, null);
    assert.deepStrictEqual(user?.siret, null);
    assert.deepStrictEqual(user?.organisation, null);
    assert.deepStrictEqual(user?.scopes, []);
  });

  it("returns null for an unknown email", async () => {
    assert.deepStrictEqual(await repository.authenticateByEmail("does-not-exist@example.com"), null);
  });
});

describe("UserRepository.findById", () => {
  let db: DenoDbContext;
  let repository: UserRepository;
  const { before: dbBefore, after: dbAfter } = makeDenoDbBeforeAfter();

  before(async () => {
    db = await dbBefore();
    repository = new UserRepository(db.connection, new UserScopeRepository(db.connection));
  });

  after(async () => {
    await dbAfter(db);
  });

  it("returns the identity of an existing user and null once deleted", async () => {
    const email = "find-by-id@example.com";
    const rows = await db.connection.query<{ _id: number }>(sql`
      INSERT INTO auth.users (email, firstname, lastname, role)
      VALUES (${email}::varchar, 'U'::varchar, 'Find'::varchar, 'territory.admin'::varchar)
      RETURNING _id
    `);
    const id = rows[0]._id;

    assert.deepStrictEqual((await repository.findById(id))?.email, email);

    await db.connection.query(sql`DELETE FROM auth.users WHERE _id = ${id}`);
    assert.deepStrictEqual(await repository.findById(id), null);
  });
});
