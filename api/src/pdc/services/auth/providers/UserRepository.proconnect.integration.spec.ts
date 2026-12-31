import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import { readTextFile } from "#/lib/file/index.ts";
import { basePath, join } from "#/lib/path/index.ts";
import sql from "#/lib/pg/sql.ts";
import { PersonalDataProvider } from "#/pdc/providers/personal-data/PersonalDataProvider.ts";
import { type DbContext, insertUser, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import { UserRepository } from "./UserRepository.ts";
import { UserScopeRepository } from "./UserScopeRepository.ts";

describe("UserRepository lien ProConnect", () => {
  let db: DbContext;
  let repository: UserRepository;
  const { before, after } = makeDbBeforeAfter();
  let seq = 0;

  const query = async <T extends Record<string, unknown>>(q: ReturnType<typeof sql>) =>
    (await db.connection.getClient().query<T>(q)).rows;

  async function createUser(): Promise<{ id: number; email: string }> {
    const email = `proconnect-${++seq}@example.com`;
    const id = await insertUser(db.connection, { email, firstname: "U", lastname: "PC", role: "registry.admin" });
    return { id, email };
  }

  const stored = async (id: number) =>
    (await query<{ proconnect_sub: string | null; proconnect_issuer: string | null }>(sql`
      SELECT proconnect_sub, proconnect_issuer FROM auth.users WHERE _id = ${id}
    `))[0];

  beforeAll(async () => {
    db = await before();
    repository = new UserRepository(db.connection, new UserScopeRepository(db.connection), new PersonalDataProvider());
  });

  afterAll(async () => {
    await after(db);
  });

  it("la migration est rejouable et pose un index unique partiel", async () => {
    const file = join(basePath(), "db", "migrations", "20261218150000-auth-users-proconnect-sub.sql");
    await db.connection.getClient().query(await readTextFile(file));
    const [index] = await query<{ def: string }>(sql`
      SELECT indexdef AS def FROM pg_indexes WHERE schemaname = 'auth' AND indexname = 'users_proconnect_sub_key'
    `);
    assert.match(index.def, /UNIQUE INDEX .* \(proconnect_sub\) WHERE \(proconnect_sub IS NOT NULL\)/);
  });

  it("premier login : enregistre le sub et l'émetteur", async () => {
    const { id } = await createUser();
    assert.deepStrictEqual(await repository.linkProConnect(id, "sub-a", "idp-a"), "linked");
    assert.deepStrictEqual(await stored(id), { proconnect_sub: "sub-a", proconnect_issuer: "idp-a" });
  });

  it("match puis mismatch sans écraser le sub enregistré", async () => {
    const { id } = await createUser();
    await repository.linkProConnect(id, "sub-b", "idp-b");
    assert.deepStrictEqual(await repository.linkProConnect(id, "sub-b", "idp-b"), "match");
    assert.deepStrictEqual(await repository.linkProConnect(id, "sub-x", "idp-b"), "mismatch");
    assert.deepStrictEqual((await stored(id)).proconnect_sub, "sub-b");
  });

  it("taken quand le sub est déjà lié à un autre compte", async () => {
    const first = await createUser();
    const second = await createUser();
    await repository.linkProConnect(first.id, "sub-c", "idp-c");
    assert.deepStrictEqual(await repository.linkProConnect(second.id, "sub-c", "idp-c"), "taken");
    assert.deepStrictEqual((await stored(second.id)).proconnect_sub, null);
  });

  it("l'index refuse deux comptes sur le même sub mais accepte plusieurs NULL", async () => {
    const first = await createUser();
    const second = await createUser();
    await query(sql`UPDATE auth.users SET proconnect_sub = 'sub-d' WHERE _id = ${first.id}`);
    await assert.rejects(
      query(sql`UPDATE auth.users SET proconnect_sub = 'sub-d' WHERE _id = ${second.id}`),
      { code: "23505" },
    );
  });

  it("unlinkProConnect remet sub et émetteur à NULL, e-mail insensible à la casse", async () => {
    const { id, email } = await createUser();
    await repository.linkProConnect(id, "sub-e", "idp-e");
    assert.deepStrictEqual(await repository.unlinkProConnect(email.toUpperCase()), [id]);
    assert.deepStrictEqual(await stored(id), { proconnect_sub: null, proconnect_issuer: null });
    assert.deepStrictEqual(await repository.linkProConnect(id, "sub-f", "idp-f"), "linked");
  });

  it("unlinkProConnect ne touche rien pour un e-mail inconnu", async () => {
    assert.deepStrictEqual(await repository.unlinkProConnect("inconnu@example.com"), []);
  });
});
