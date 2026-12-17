import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";

import sql from "#/lib/pg/sql.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/dbMacro.ts";

import { UserScopeRepository } from "./UserScopeRepository.ts";

describe("UserScopeRepository", () => {
  let db: DbContext;
  let repository: UserScopeRepository;
  const { before, after } = makeDbBeforeAfter();
  let seq = 0;
  const seededOperatorId = 1; // maxiCovoit (seeds)

  // Crée un territory_group rattaché à la company seed (dinum, _id=1).
  async function ensureTerritory(id: number): Promise<void> {
    await db.connection.getClient().query(sql`
      INSERT INTO territory.territory_group (_id, company_id, name)
      VALUES (${id}::int, 1::int, ${`Test territoire ${id}`}::varchar)
      ON CONFLICT DO NOTHING
    `);
  }

  // Crée un utilisateur nu (sans scope) et renvoie son _id.
  async function createUser(role = "territory.admin"): Promise<number> {
    const email = `user-scope-${++seq}@example.com`;
    const { rows } = await db.connection.getClient().query<{ _id: number }>(sql`
      INSERT INTO auth.users (email, firstname, lastname, role)
      VALUES (${email}::varchar, 'U'::varchar, 'Scope'::varchar, ${role}::varchar)
      RETURNING _id
    `);
    return rows[0]._id;
  }

  // Utilisateur avec un unique territoire par défaut.
  async function seedUserWithTerritory(territoryId: number): Promise<number> {
    const uid = await createUser();
    await ensureTerritory(territoryId);
    await repository.addTerritory(uid, territoryId, true);
    return uid;
  }

  beforeAll(async () => {
    db = await before();
    repository = new UserScopeRepository(db.connection);
  });

  afterAll(async () => {
    await after(db);
  });

  it("findDefault returns the default scope", async () => {
    const uid = await seedUserWithTerritory(200);
    assert.deepStrictEqual(await repository.findDefault(uid), { territory_id: 200 });
  });

  it("userHasTerritory is false for a non-granted territory", async () => {
    const uid = await seedUserWithTerritory(201);
    assert.deepStrictEqual(await repository.userHasTerritory(uid, 999), false);
    assert.deepStrictEqual(await repository.userHasTerritory(uid, 201), true);
  });

  it("removeTerritory promotes another scope as default", async () => {
    const uid = await createUser();
    await ensureTerritory(202);
    await ensureTerritory(203);
    await repository.addTerritory(uid, 202, true);
    await repository.addTerritory(uid, 203, false);

    await repository.removeTerritory(uid, 202);

    assert.deepStrictEqual(await repository.userHasTerritory(uid, 202), false);
    assert.deepStrictEqual(await repository.findDefault(uid), { territory_id: 203 });
  });

  it("removeTerritory refuses to drop the last scope", async () => {
    const uid = await seedUserWithTerritory(204);
    await assertRejects(() => repository.removeTerritory(uid, 204));
    assert.deepStrictEqual(await repository.userHasTerritory(uid, 204), true);
  });

  it("refuses a second operator scope (single_operator constraint)", async () => {
    const uid = await createUser("operator.admin");
    await repository.setOperator(uid, seededOperatorId);
    await assertRejects(() => repository.setOperator(uid, seededOperatorId));
  });

  it("refuses mixing an operator and a territory scope (homogeneity constraint)", async () => {
    const uid = await createUser("operator.admin");
    await repository.setOperator(uid, seededOperatorId);
    await ensureTerritory(205);
    await assertRejects(() => repository.addTerritory(uid, 205, false));
  });

  describe("organismes supprimés", () => {
    const softDeleteTerritory = (id: number) =>
      db.connection.getClient().query(
        sql`UPDATE territory.territory_group SET deleted_at = NOW() WHERE _id = ${id}::int`,
      );

    it("ignore un territoire supprimé en lecture", async () => {
      const uid = await createUser();
      await ensureTerritory(210);
      await ensureTerritory(211);
      await repository.addTerritory(uid, 210, true);
      await repository.addTerritory(uid, 211, false);
      await softDeleteTerritory(210);

      assert.deepStrictEqual(await repository.findDefault(uid), { territory_id: 211 });
      assert.deepStrictEqual((await repository.findByUser(uid)).map((s) => s.territory_id), [211]);
      assert.deepStrictEqual(await repository.userHasTerritory(uid, 210), false);
      assert.deepStrictEqual(await repository.userHasTerritory(uid, 211), true);
    });

    it("renvoie aucun périmètre quand tous les rattachements sont supprimés", async () => {
      const uid = await seedUserWithTerritory(212);
      await softDeleteTerritory(212);

      assert.deepStrictEqual(await repository.findDefault(uid), null);
      assert.deepStrictEqual(await repository.findByUser(uid), []);
    });

    it("ignore un opérateur supprimé et conserve la ligne de rattachement", async () => {
      const { rows: [{ _id: operatorId }] } = await db.connection.getClient().query<{ _id: number }>(sql`
        INSERT INTO operator.operators (name, siret, deleted_at)
        VALUES ('Opérateur supprimé'::varchar, '12345678901234'::varchar, NOW())
        RETURNING _id
      `);
      const uid = await createUser("operator.admin");
      await repository.setOperator(uid, operatorId);

      assert.deepStrictEqual(await repository.findDefault(uid), null);
      assert.deepStrictEqual(await repository.userHasOperator(uid, operatorId), false);
      assert.deepStrictEqual(await repository.userIdsByOperator(operatorId), [uid]);
    });
  });
});
