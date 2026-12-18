import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import sql from "#/lib/pg/sql.ts";
import { NotFoundException } from "#/ilos/common/index.ts";
import { assertRejects } from "#/lib/test/assert.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import { TerritoryRepositoryProvider } from "./TerritoryRepositoryProvider.ts";

describe("TerritoryRepositoryProvider", () => {
  let db: DbContext;
  let repository: TerritoryRepositoryProvider;
  const { before, after } = makeDbBeforeAfter();

  beforeAll(async () => {
    db = await before();
    repository = new TerritoryRepositoryProvider(db.connection);
  });

  afterAll(async () => {
    await after(db);
  });

  it("delete twice: 404 the second time", async () => {
    const { rows } = await db.connection.getClient().query<{ _id: number }>(sql`
      INSERT INTO territory.territory_group (name, company_id) VALUES ('Territoire supprimé', NULL) RETURNING _id
    `);
    await repository.delete(rows[0]._id);
    await assertRejects(() => repository.delete(rows[0]._id), NotFoundException);
  });

  it("list includes territories without company", async () => {
    const { rows } = await db.connection.getClient().query<{ _id: number }>(sql`
      INSERT INTO territory.territory_group (name, company_id)
      VALUES ('SCoT sans entreprise', NULL)
      RETURNING _id
    `);

    const result = await repository.list({ search: "scot sans entreprise" });

    assert.deepStrictEqual(result.data, [{ _id: rows[0]._id, name: "SCoT sans entreprise", siret: null }] as never);
    assert.deepStrictEqual(result.meta.pagination.total, 1);
  });

  it("list search ignores case and ranks prefix matches first", async () => {
    await db.connection.getClient().query(sql`
      INSERT INTO territory.territory_group (name, company_id)
      VALUES ('Zone Métropole Test', NULL), ('Métropole Test Accent', NULL)
    `);

    const result = await repository.list({ search: "MÉTROPOLE TEST" });

    assert.deepStrictEqual(
      result.data.map((t) => t.name),
      ["Métropole Test Accent", "Zone Métropole Test"],
    );
    assert.deepStrictEqual(result.meta.pagination.total, 2);
  });

  it("list honours limit while total counts every match", async () => {
    const result = await repository.list({ search: "métropole test", limit: 1 });

    assert.deepStrictEqual(result.data.length, 1);
    assert.deepStrictEqual(result.meta.pagination.limit, 1);
    assert.deepStrictEqual(result.meta.pagination.total, 2);
  });

  // La modale utilisateur ne charge plus de liste bornée à 200 : la recherche doit atteindre tout le catalogue.
  describe("list search over a large catalogue", () => {
    beforeAll(async () => {
      await db.connection.getClient().query(sql`
        INSERT INTO territory.territory_group (name, company_id)
        SELECT 'Catalogue ' || lpad(n::text, 4, '0'), NULL FROM generate_series(1, 250) AS n
      `);
      await db.connection.getClient().query(sql`
        INSERT INTO territory.territory_group (name, company_id) VALUES ('Zzz périmètre sur mesure', NULL)
      `);
    });

    it("finds a territory beyond the 200th by name", async () => {
      const result = await repository.list({ search: "catalogue 0250", limit: 20 });

      assert.deepStrictEqual(result.data.map((t) => t.name), ["Catalogue 0250"]);
    });

    it("finds a custom territory sorted last alphabetically", async () => {
      const result = await repository.list({ search: "sur mesure", limit: 20 });

      assert.deepStrictEqual(result.data.map((t) => t.name), ["Zzz périmètre sur mesure"]);
    });

    it("pages through every match with offset", async () => {
      const last = await repository.list({ search: "catalogue", limit: 200, offset: 200 });

      assert.deepStrictEqual(last.meta.pagination.total, 250);
      assert.deepStrictEqual(last.data.length, 50);
    });
  });

  describe("restriction to a set of territories", () => {
    let ids: number[];

    beforeAll(async () => {
      const { rows } = await db.connection.getClient().query<{ _id: number }>(sql`
        INSERT INTO territory.territory_group (name, company_id)
        VALUES ('Périmètre restreint A', NULL), ('Périmètre restreint B', NULL), ('Périmètre restreint C', NULL)
        RETURNING _id
      `);
      ids = rows.map((r) => r._id);
    });

    it("returns only the given territories", async () => {
      const result = await repository.list({ search: "restreint", territory_ids: [ids[0], ids[2]] });
      assert.deepStrictEqual(result.data.map((t) => t._id), [ids[0], ids[2]]);
      assert.deepStrictEqual(result.meta.pagination.total, 2);
    });

    it("applies the id filter inside the set", async () => {
      assert.deepStrictEqual((await repository.list({ id: ids[1], territory_ids: [ids[0]] })).data, []);
      assert.deepStrictEqual((await repository.list({ id: ids[0], territory_ids: [ids[0]] })).data.length, 1);
    });

    it("paginates inside the set", async () => {
      const result = await repository.list({ search: "restreint", territory_ids: ids, limit: 1, offset: 1 });
      assert.deepStrictEqual(result.data.length, 1);
      assert.deepStrictEqual(result.meta.pagination.total, 3);
    });

    it("returns nothing for an empty set", async () => {
      const result = await repository.list({ territory_ids: [] });
      assert.deepStrictEqual(result.data, []);
      assert.deepStrictEqual(result.meta.pagination.total, 0);
    });

    it("filters on id 0 instead of ignoring it", async () => {
      assert.deepStrictEqual((await repository.list({ id: 0 })).data, []);
    });
  });
});
