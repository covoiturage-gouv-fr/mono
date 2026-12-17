import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { type ContextType, ForbiddenException, NotFoundException } from "#/ilos/common/index.ts";
import { UpdateUserAction } from "./UpdateUserAction.ts";

describe("UpdateUserAction", () => {
  const updated: number[] = [];
  const purged: number[] = [];
  let access: { role: string; foreign_scopes: number } | null = { role: "territory.user", foreign_scopes: 0 };
  let inScope = true;

  const repository = {
    findUserAccess: async () => access,
    updateUser: async ({ id }: { id: number }) => {
      updated.push(id);
      return { success: true, message: `user ${id} updated`, id };
    },
  };
  const sessionRepository = { destroyByUser: async (id: number) => void purged.push(id) };
  const userScopeRepository = { userHasTerritory: async () => inScope, userHasOperator: async () => inScope };
  // deno-lint-ignore no-explicit-any
  const action = new UpdateUserAction(repository as any, sessionRepository as any, userScopeRepository as any);

  const territoryAdmin: ContextType = {
    call: { user: { _id: 1, role: "territory.admin", permissions: [], territory_id: 5 } },
    channel: { service: "proxy" },
  };
  const registryAdmin: ContextType = {
    call: { user: { _id: 2, role: "registry.admin", permissions: ["registry.user.manageScopes"] } },
    channel: { service: "proxy" },
  };
  const params = { id: 9, firstname: "A", lastname: "B", email: "a@example.com", role: "territory.user" as const };

  const reset = () => {
    updated.length = 0;
    purged.length = 0;
    access = { role: "territory.user", foreign_scopes: 0 };
    inScope = true;
  };

  it("modifie un compte du périmètre, de rang inférieur", async () => {
    reset();
    assert.deepStrictEqual((await action.handle(params, territoryAdmin)).id, 9);
    assert.deepStrictEqual(updated, [9]);
    assert.deepStrictEqual(purged, [9]);
  });

  it("modifie un compte de même rang et de même famille", async () => {
    reset();
    access = { role: "territory.admin", foreign_scopes: 0 };
    await action.handle(params, territoryAdmin);
    assert.deepStrictEqual(updated, [9]);
  });

  it("404 hors du périmètre de l'appelant", async () => {
    reset();
    inScope = false;
    await assertRejects(() => action.handle(params, territoryAdmin), NotFoundException);
    assert.deepStrictEqual(updated, []);
  });

  it("403 si le compte a un rattachement hors du périmètre actif", async () => {
    reset();
    access = { role: "territory.user", foreign_scopes: 1 };
    await assertRejects(() => action.handle(params, territoryAdmin), ForbiddenException);
    assert.deepStrictEqual(updated, []);
  });

  it("403 si le rôle actuel du compte est d'un rang supérieur", async () => {
    reset();
    access = { role: "registry.admin", foreign_scopes: 0 };
    await assertRejects(() => action.handle(params, territoryAdmin), ForbiddenException);
    assert.deepStrictEqual(updated, []);
  });

  it("403 si le rôle actuel du compte est d'une autre famille", async () => {
    reset();
    access = { role: "operator.user", foreign_scopes: 0 };
    await assertRejects(() => action.handle(params, territoryAdmin), ForbiddenException);
    assert.deepStrictEqual(updated, []);
  });

  it("la permission manageScopes lève ces contrôles", async () => {
    reset();
    access = { role: "operator.admin", foreign_scopes: 3 };
    await action.handle(params, registryAdmin);
    assert.deepStrictEqual(updated, [9]);
  });
});
