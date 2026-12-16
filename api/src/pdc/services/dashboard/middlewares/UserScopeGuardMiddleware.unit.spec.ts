import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { type ContextType, ForbiddenException } from "#/ilos/common/index.ts";
import { roleFamily, roleRank, UserScopeGuardMiddleware } from "./UserScopeGuardMiddleware.ts";

describe("UserScopeGuardMiddleware", () => {
  const middleware = new UserScopeGuardMiddleware();
  const next = async () => "next() called";

  const ctx = (user: Record<string, unknown>): ContextType => ({
    call: { user },
    channel: { service: "proxy" },
  });

  const registryAdmin = { role: "registry.admin", permissions: ["registry.user.manageScopes", "registry.user.create"] };
  const territoryAdmin = { role: "territory.admin", permissions: ["territory.user.create"], territory_id: 1 };
  const operatorAdmin = { role: "operator.admin", permissions: ["operator.user.create"], operator_id: 1 };

  it("roleRank: registry.admin outranks territory.admin outranks territory.user", () => {
    assert.deepStrictEqual(roleRank("registry.admin") > roleRank("territory.admin"), true);
    assert.deepStrictEqual(roleRank("territory.admin") > roleRank("territory.user"), true);
    assert.deepStrictEqual(roleRank("registry.user") > roleRank("territory.admin"), true);
    assert.deepStrictEqual(roleRank("unknown"), 0);
  });

  it("403 when territory.admin assigns role registry.admin (hierarchy)", async () => {
    await assertRejects(
      () => middleware.process({ role: "registry.admin" }, ctx(territoryAdmin), next, undefined),
      ForbiddenException,
    );
  });

  it("403 when territory.admin assigns role registry.user (hierarchy)", async () => {
    await assertRejects(
      () => middleware.process({ role: "registry.user" }, ctx(territoryAdmin), next, undefined),
      ForbiddenException,
    );
  });

  it("OK when territory.admin assigns a peer territory.admin", async () => {
    assert.deepStrictEqual(
      await middleware.process({ role: "territory.admin" }, ctx(territoryAdmin), next, undefined),
      "next() called",
    );
  });

  it("OK when registry.admin creates a registry.admin peer", async () => {
    assert.deepStrictEqual(
      await middleware.process({ role: "registry.admin" }, ctx(registryAdmin), next, undefined),
      "next() called",
    );
  });

  it("403 when territory.admin provides login_siret (privileged field)", async () => {
    await assertRejects(
      () =>
        middleware.process(
          { role: "territory.admin", login_siret: "12345678900012" },
          ctx(territoryAdmin),
          next,
          undefined,
        ),
      ForbiddenException,
    );
  });

  it("403 when territory.admin grants a foreign territory", async () => {
    await assertRejects(
      () =>
        middleware.process(
          { role: "territory.admin", scopes: [{ territory_id: 1 }, { territory_id: 2 }] },
          ctx(territoryAdmin),
          next,
          undefined,
        ),
      ForbiddenException,
    );
  });

  // territory_id vient du corps de la requête : tolérer « son propre territoire » laisserait
  // un appelant remplacer tout le pivot d'un compte multi-territoire par ce seul périmètre.
  it("403 when territory.admin re-submits even his own territory", async () => {
    await assertRejects(
      () =>
        middleware.process(
          { role: "territory.user", scopes: [{ territory_id: 1, is_default: true }] },
          ctx(territoryAdmin),
          next,
          undefined,
        ),
      ForbiddenException,
    );
  });

  it("OK when territory.admin sends no scopes at all (formulaire courant)", async () => {
    assert.deepStrictEqual(
      await middleware.process(
        { role: "territory.user", territory_id: 1 },
        ctx(territoryAdmin),
        next,
        undefined,
      ),
      "next() called",
    );
  });

  it("OK when registry.admin provides login_siret + scopes", async () => {
    assert.deepStrictEqual(
      await middleware.process(
        { role: "registry.admin", login_siret: "12345678900012", scopes: [{ territory_id: 1 }, { territory_id: 2 }] },
        ctx(registryAdmin),
        next,
        undefined,
      ),
      "next() called",
    );
  });
  it("roleFamily: préfixe du rôle", () => {
    assert.deepStrictEqual(roleFamily("territory.admin"), "territory");
    assert.deepStrictEqual(roleFamily("operator.user"), "operator");
    assert.deepStrictEqual(roleFamily(""), "");
  });

  it("403 when territory.admin assigns role operator.admin (famille)", async () => {
    await assertRejects(
      () => middleware.process({ role: "operator.admin" }, ctx(territoryAdmin), next, undefined),
      ForbiddenException,
    );
  });

  it("403 when operator.admin assigns role territory.user (famille)", async () => {
    await assertRejects(
      () => middleware.process({ role: "territory.user" }, ctx(operatorAdmin), next, undefined),
      ForbiddenException,
    );
  });

  it("OK when operator.admin assigns role operator.user (même famille)", async () => {
    assert.deepStrictEqual(
      await middleware.process({ role: "operator.user" }, ctx(operatorAdmin), next, undefined),
      "next() called",
    );
  });

  it("OK when registry.admin assigns role operator.admin (franchit les familles)", async () => {
    assert.deepStrictEqual(
      await middleware.process({ role: "operator.admin" }, ctx(registryAdmin), next, undefined),
      "next() called",
    );
  });
});
