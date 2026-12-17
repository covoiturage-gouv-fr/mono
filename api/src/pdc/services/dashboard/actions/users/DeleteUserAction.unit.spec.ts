import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { type ContextType, ForbiddenException, NotFoundException } from "#/ilos/common/index.ts";
import { DeleteUserAction } from "./DeleteUserAction.ts";

describe("DeleteUserAction", () => {
  const deleted: number[] = [];
  const purged: number[] = [];
  let access: { role: string; foreign_scopes: number } | null = { role: "territory.user", foreign_scopes: 0 };
  const repository = {
    findUserAccess: async () => access,
    deleteUser: async ({ id }: { id: number }) => {
      deleted.push(id);
      return { success: true, message: `user ${id} deleted`, outcome: "user_deleted" as const };
    },
  };
  const sessionRepository = {
    destroyByUser: async (id: number) => {
      purged.push(id);
    },
  };
  let inScope = true;
  const userScopeRepository = { userHasTerritory: async () => inScope, userHasOperator: async () => inScope };
  // deno-lint-ignore no-explicit-any
  const action = new DeleteUserAction(repository as any, sessionRepository as any, userScopeRepository as any);

  const ctx = (id: number): ContextType => ({
    call: { user: { _id: id, role: "registry.admin", permissions: ["registry.user.manageScopes"] } },
    channel: { service: "proxy" },
  });
  const territoryAdmin: ContextType = {
    call: { user: { _id: 1, role: "territory.admin", permissions: [], territory_id: 5 } },
    channel: { service: "proxy" },
  };

  it("403 sur son propre compte", async () => {
    await assertRejects(() => action.handle({ id: 9 }, ctx(9)), ForbiddenException);
    assert.deepStrictEqual(deleted, []);
    assert.deepStrictEqual(purged, []);
  });

  it("supprime un autre compte et purge ses sessions", async () => {
    assert.deepStrictEqual((await action.handle({ id: 4 }, ctx(9))).outcome, "user_deleted");
    assert.deepStrictEqual(deleted, [4]);
    assert.deepStrictEqual(purged, [4]);
  });

  it("répond quand même si la purge des sessions échoue", async () => {
    const failing = {
      destroyByUser: () => Promise.reject(new Error("redis down")),
    };
    // deno-lint-ignore no-explicit-any
    const degraded = new DeleteUserAction(repository as any, failing as any, userScopeRepository as any);
    assert.deepStrictEqual((await degraded.handle({ id: 5 }, ctx(9))).outcome, "user_deleted");
    assert.deepStrictEqual(deleted, [4, 5]);
  });

  it("404 sur un compte hors périmètre, même d'une autre famille", async () => {
    inScope = false;
    access = { role: "operator.user", foreign_scopes: 0 };
    await assertRejects(() => action.handle({ id: 6 }, territoryAdmin), NotFoundException);
    inScope = true;
    assert.deepStrictEqual(deleted.includes(6), false);
  });

  it("404 sur un compte inexistant", async () => {
    inScope = false;
    access = null;
    await assertRejects(() => action.handle({ id: 6 }, territoryAdmin), NotFoundException);
    inScope = true;
    access = { role: "territory.user", foreign_scopes: 0 };
  });

  it("403 sur un compte de rang supérieur, sans suppression", async () => {
    access = { role: "registry.admin", foreign_scopes: 0 };
    await assertRejects(() => action.handle({ id: 6 }, territoryAdmin), ForbiddenException);
    assert.deepStrictEqual(deleted.includes(6), false);
  });

  it("403 sur un compte d'une autre famille", async () => {
    access = { role: "operator.user", foreign_scopes: 0 };
    await assertRejects(() => action.handle({ id: 6 }, territoryAdmin), ForbiddenException);
    assert.deepStrictEqual(deleted.includes(6), false);
  });

  it("un compte rattaché à plusieurs périmètres reste supprimable (libère le périmètre)", async () => {
    access = { role: "territory.user", foreign_scopes: 2 };
    assert.deepStrictEqual((await action.handle({ id: 7 }, territoryAdmin)).outcome, "user_deleted");
    assert.deepStrictEqual(deleted.includes(7), true);
  });

  it("la permission manageScopes lève le contrôle de rôle", async () => {
    access = { role: "registry.admin", foreign_scopes: 0 };
    assert.deepStrictEqual((await action.handle({ id: 8 }, ctx(2))).outcome, "user_deleted");
  });
});
