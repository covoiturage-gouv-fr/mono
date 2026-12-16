import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { type ContextType, ForbiddenException } from "#/ilos/common/index.ts";
import { OwnScopeGuardMiddleware } from "./OwnScopeGuardMiddleware.ts";

describe("OwnScopeGuardMiddleware", () => {
  const middleware = new OwnScopeGuardMiddleware();
  const next = async () => "next() called";

  const ctx = (user: Record<string, unknown>): ContextType => ({
    call: { user },
    channel: { service: "proxy" },
  });

  const operatorUser = { role: "operator.admin", operator_id: 1 };
  const territoryUser = { role: "territory.admin", territory_id: 1 };
  const registryAdmin = { role: "registry.admin" };

  it("403 sur l'opérateur d'un tiers", async () => {
    await assertRejects(
      () => middleware.process({ operator_id: [2] }, ctx(operatorUser), next),
      ForbiddenException,
    );
  });

  it("403 sur le territoire d'un tiers", async () => {
    await assertRejects(
      () => middleware.process({ territory_id: 2 }, ctx(territoryUser), next),
      ForbiddenException,
    );
  });

  it("OK sur son propre périmètre", async () => {
    assert.deepStrictEqual(await middleware.process({ operator_id: [1] }, ctx(operatorUser), next), "next() called");
    assert.deepStrictEqual(await middleware.process({ territory_id: 1 }, ctx(territoryUser), next), "next() called");
  });

  it("OK quand l'appelant ne précise pas de périmètre", async () => {
    assert.deepStrictEqual(await middleware.process({}, ctx(operatorUser), next), "next() called");
  });

  it("OK pour un rôle registry : accès à tout", async () => {
    assert.deepStrictEqual(
      await middleware.process({ operator_id: [2], territory_id: [3] }, ctx(registryAdmin), next),
      "next() called",
    );
  });

  it("403 pour un rôle opérateur sans opérateur en session", async () => {
    for (const role of ["operator.admin", "operator.application"]) {
      await assertRejects(() => middleware.process({}, ctx({ role }), next), ForbiddenException);
      await assertRejects(() => middleware.process({ operator_id: [2] }, ctx({ role }), next), ForbiddenException);
    }
  });

  it("403 pour un rôle territoire sans territoire en session", async () => {
    await assertRejects(() => middleware.process({}, ctx({ role: "territory.user" }), next), ForbiddenException);
    await assertRejects(
      () => middleware.process({ territory_id: [2] }, ctx({ role: "territory.user" }), next),
      ForbiddenException,
    );
  });

  it("403 pour un rôle territoire qui fournit un geo_selector", async () => {
    await assertRejects(
      () => middleware.process({ geo_selector: { com: ["75056"] } }, ctx(territoryUser), next),
      ForbiddenException,
    );
  });

  it("403 pour une session rattachée à un territoire, quel que soit le rôle, qui fournit un geo_selector", async () => {
    await assertRejects(
      () =>
        middleware.process(
          { geo_selector: { com: ["75056"] } },
          ctx({ role: "registry.admin", territory_id: 1 }),
          next,
        ),
      ForbiddenException,
    );
  });

  it("OK pour un rôle registry sans territoire avec un geo_selector", async () => {
    assert.deepStrictEqual(
      await middleware.process({ geo_selector: { com: ["75056"] } }, ctx(registryAdmin), next),
      "next() called",
    );
  });

  it("403 pour une session rattachée à un territoire avec un geo_selector vide", async () => {
    await assertRejects(
      () => middleware.process({ geo_selector: {} }, ctx(territoryUser), next),
      ForbiddenException,
    );
  });

  it("OK pour un rôle opérateur avec un geo_selector", async () => {
    assert.deepStrictEqual(
      await middleware.process({ geo_selector: { com: ["75056"] } }, ctx(operatorUser), next),
      "next() called",
    );
  });
});
