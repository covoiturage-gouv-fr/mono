import { assertEquals, assertExists } from "dep:assert";
import { afterAll, beforeAll, describe, it } from "dep:testing-bdd";

import sql from "@/lib/pg/sql.ts";
import { type DenoDbContext, makeDenoDbBeforeAfter } from "@/pdc/providers/test/dbMacro.ts";

import { CredentialsRepository } from "./CredentialsRepository.ts";

describe("CredentialsRepository", () => {
  let db: DenoDbContext;
  let repository: CredentialsRepository;
  const { before, after } = makeDenoDbBeforeAfter();

  async function createUser(role = "operator.admin"): Promise<number> {
    const rows = await db.connection.query<{ _id: number }>(sql`
      INSERT INTO auth.users (email, firstname, lastname, role)
      VALUES (${`cred-${crypto.randomUUID()}@example.com`}::varchar, 'Ada'::varchar, 'Lovelace'::varchar, ${role}::varchar)
      RETURNING _id
    `);
    return rows[0]._id;
  }

  beforeAll(async () => {
    db = await before();
    repository = new CredentialsRepository(db.connection);
  });

  afterAll(async () => {
    await after(db);
  });

  it("creates a row and reads it back with the creator name", async () => {
    const userId = await createUser();
    await repository.create({ token_id: "t-create", operator_id: 1, label: "Prod", created_by: userId });

    const meta = (await repository.findByTokenIds(["t-create", "t-unknown"])).get("t-create");

    assertExists(meta);
    assertEquals(meta.label, "Prod");
    assertEquals(meta.created_by_firstname, "Ada");
    assertEquals(meta.created_by_lastname, "Lovelace");
    assertEquals(meta.created_by_role, "operator.admin");
    assertExists(meta.created_at);
    assertEquals(meta.last_used_at, null);
  });

  it("exposes the creator role so a registry agent can be told apart", async () => {
    const userId = await createUser("registry.admin");
    await repository.create({ token_id: "t-registry", operator_id: 1, label: null, created_by: userId });

    const meta = (await repository.findByTokenIds(["t-registry"])).get("t-registry");

    assertEquals(meta?.created_by_role, "registry.admin");
  });

  it("returns an empty map for no ids and omits unknown keys", async () => {
    assertEquals((await repository.findByTokenIds([])).size, 0);
    assertEquals((await repository.findByTokenIds(["nope"])).size, 0);
  });

  it("keeps the row with a null creator when the user is deleted", async () => {
    const userId = await createUser();
    await repository.create({ token_id: "t-orphan", operator_id: 1, label: null, created_by: userId });
    await db.connection.query(sql`DELETE FROM auth.users WHERE _id = ${userId}::int`);

    const meta = (await repository.findByTokenIds(["t-orphan"])).get("t-orphan");

    assertExists(meta);
    assertEquals(meta.created_by_firstname, null);
  });

  it("touch updates last_used_at of an existing row, created_at untouched", async () => {
    await repository.create({ token_id: "t-touch", operator_id: 1, label: "L", created_by: null });
    const before = (await repository.findByTokenIds(["t-touch"])).get("t-touch");

    await repository.touch("t-touch", 1);
    const meta = (await repository.findByTokenIds(["t-touch"])).get("t-touch");

    assertExists(meta?.last_used_at);
    assertEquals(meta.created_at, before?.created_at);
    assertEquals(meta.label, "L");
  });

  it("touch creates a row without created_at for a key seen only at use", async () => {
    await repository.touch("t-legacy", 2);

    const meta = (await repository.findByTokenIds(["t-legacy"])).get("t-legacy");

    assertExists(meta?.last_used_at);
    assertEquals(meta.created_at, null);
    assertEquals(meta.label, null);
  });

  it("deletes the given rows only", async () => {
    await repository.create({ token_id: "t-del-1", operator_id: 1, label: null, created_by: null });
    await repository.create({ token_id: "t-del-2", operator_id: 1, label: null, created_by: null });

    await repository.delete(["t-del-1"]);
    await repository.delete([]);

    const found = await repository.findByTokenIds(["t-del-1", "t-del-2"]);
    assertEquals([...found.keys()], ["t-del-2"]);
  });
});
