import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import pg from "pg";
import { ConflictException, NotFoundException } from "#/ilos/common/index.ts";
import { PersonalDataProvider } from "#/pdc/providers/personal-data/PersonalDataProvider.ts";
import { UsersRepository } from "./UsersRepository.ts";

type Query = { text: string; values: unknown[] };

describe("UsersRepository (e-mail)", () => {
  const queries: Query[] = [];
  let taken = false;
  let insertError: Error | null = null;
  let updatedRows: unknown[] = [{ _id: 7 }];
  const scopes: Array<[number, number, boolean]> = [];

  const run = (q: Query | string) => {
    if (typeof q === "string") return Promise.resolve({ rows: [] });
    queries.push(q);
    if (q.text.includes("SELECT user_id")) return Promise.resolve({ rows: taken ? [{ _id: 99 }] : [] });
    if (q.text.includes("INSERT INTO") || q.text.includes("UPDATE")) {
      if (insertError) return Promise.reject(insertError);
      return Promise.resolve({ rows: q.text.includes("UPDATE") ? updatedRows : [{ _id: 7 }] });
    }
    return Promise.resolve({ rows: [] });
  };
  const connection = {
    getClient: () => ({
      query: run,
      connect: async () => ({ query: run, release: () => {} }),
    }),
  };
  const userScopeRepository = {
    addTerritory: async (userId: number, territoryId: number, isDefault: boolean) => {
      scopes.push([userId, territoryId, isDefault]);
    },
  };
  // deno-lint-ignore no-explicit-any
  const repository = new UsersRepository(connection as any, userScopeRepository as any, new PersonalDataProvider());

  const base = { firstname: "A", lastname: "B", role: "territory.user" as const, territory_id: 5 };
  const reset = () => {
    queries.length = 0;
    scopes.length = 0;
    taken = false;
    insertError = null;
    updatedRows = [{ _id: 7 }];
  };

  it("404 sur la modification d'un compte inexistant", async () => {
    reset();
    updatedRows = [];
    await assertRejects(() => repository.updateUser({ ...base, id: 404, email: "a@example.com" }), NotFoundException);
  });

  it("crée le compte avec l'e-mail en minuscules et renvoie l'id seul", async () => {
    reset();
    const result = await repository.createUser({ ...base, email: "  Jean.Dupont@Example.COM " });
    assert.deepStrictEqual(result, { success: true, message: "user 7 created", id: 7 });
    const insert = queries.find((q) => q.text.includes("INSERT INTO"))!;
    assert.deepStrictEqual(insert.values.includes("jean.dupont@example.com"), true);
  });

  it("scopes vide : retombe sur territory_id", async () => {
    reset();
    await repository.createUser({ ...base, email: "a@example.com", scopes: [] });
    assert.deepStrictEqual(scopes, [[7, 5, true]]);
  });

  it("409 si un autre compte porte déjà l'e-mail (create)", async () => {
    reset();
    taken = true;
    const error = await assertRejects(
      () => repository.createUser({ ...base, email: "A@example.com" }),
      ConflictException,
    );
    assert.deepStrictEqual(error.rpcError?.data, "Un compte existe déjà avec cet e-mail");
    assert.deepStrictEqual(queries.some((q) => q.text.includes("INSERT INTO")), false);
  });

  it("409 si un autre compte porte déjà l'e-mail (update)", async () => {
    reset();
    taken = true;
    await assertRejects(
      () => repository.updateUser({ ...base, id: 3, email: "a@example.com" }),
      ConflictException,
    );
    assert.deepStrictEqual(queries.some((q) => q.text.includes("UPDATE")), false);
  });

  it("update : e-mail en minuscules, id dans le résultat", async () => {
    reset();
    const result = await repository.updateUser({ ...base, id: 3, email: "A@Example.com" });
    assert.deepStrictEqual(result, { success: true, message: "user 3 updated", id: 3 });
    const update = queries.find((q) => q.text.includes("UPDATE"))!;
    assert.deepStrictEqual(update.values.includes("a@example.com"), true);
  });

  it("convertit la violation d'unicité Postgres en 409", async () => {
    reset();
    insertError = Object.assign(new pg.DatabaseError("duplicate key", 0, "error"), { code: "23505" });
    await assertRejects(() => repository.createUser({ ...base, email: "a@example.com" }), ConflictException);
  });

  it("findUserAccess compare aux rattachements de l'appelant", async () => {
    reset();
    assert.deepStrictEqual(await repository.findUserAccess(3, { _id: 12 }), null);
    const q = queries[0];
    assert.deepStrictEqual(q.text.includes("NOT EXISTS"), true);
    assert.deepStrictEqual(q.values.includes(12) && q.values.includes(3), true);
  });

  it("laisse passer les autres erreurs Postgres", async () => {
    reset();
    insertError = new Error("boom");
    await assertRejects(() => repository.createUser({ ...base, email: "a@example.com" }), Error, "boom");
  });
});
