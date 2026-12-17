import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { type ContextType, InvalidParamsException } from "#/ilos/common/index.ts";
import type { SendWelcomeEmailParams } from "#/pdc/services/dashboard/interfaces/BrevoProviderInterface.ts";
import { CreateUserAction } from "./CreateUserAction.ts";

describe("CreateUserAction", () => {
  const appUrl = "https://partenaire.example.com";
  const config = { get: (k: string, d?: unknown) => (k === "app_url" ? appUrl : d) };
  const repository = {
    createUser: async () => ({ success: true, message: "ok", id: 7 }),
  };
  const operatorsRepository = { getOperatorById: async () => ({ siret: "12345678901234" }) };
  const territoriesRepository = { getTerritoryById: async () => null };

  const ctx: ContextType = {
    call: { user: { _id: 1, role: "operator.admin", permissions: [], operator_id: 3 } },
    channel: { service: "proxy" },
  };
  const params = { email: "u@example.com", firstname: "A", lastname: "B", role: "operator.user", operator_id: 3 };

  function makeAction(brevo: { sendWelcomeEmail: (p: SendWelcomeEmailParams) => Promise<void> }) {
    return new CreateUserAction(
      // deno-lint-ignore no-explicit-any
      repository as any,
      // deno-lint-ignore no-explicit-any
      operatorsRepository as any,
      // deno-lint-ignore no-explicit-any
      territoriesRepository as any,
      // deno-lint-ignore no-explicit-any
      brevo as any,
      // deno-lint-ignore no-explicit-any
      config as any,
    );
  }

  it("envoie l'URL du front comme login_url", async () => {
    const sent: SendWelcomeEmailParams[] = [];
    const action = makeAction({ sendWelcomeEmail: async (p) => void sent.push(p) });

    // deno-lint-ignore no-explicit-any
    await action.handle(params as any, ctx);

    assert.deepStrictEqual(sent, [{ email: "u@example.com", siret: "12345678901234", login_url: appUrl }]);
  });

  it("l'e-mail affiche le SIRET de connexion saisi quand il existe", async () => {
    const sent: SendWelcomeEmailParams[] = [];
    const action = makeAction({ sendWelcomeEmail: async (p) => void sent.push(p) });

    // deno-lint-ignore no-explicit-any
    await action.handle({ ...params, login_siret: "98765432100012" } as any, ctx);

    assert.deepStrictEqual(sent[0].siret, "98765432100012");
  });

  it("un échec Brevo ne fait pas échouer la création", async () => {
    const action = makeAction({ sendWelcomeEmail: () => Promise.reject(new Error("brevo down")) });

    // deno-lint-ignore no-explicit-any
    const result = await action.handle(params as any, ctx);

    assert.deepStrictEqual(result.id, 7);
  });

  describe("cohérence rôle / périmètre", () => {
    const registryCtx: ContextType = {
      call: { user: { _id: 1, role: "registry.admin", permissions: ["registry.user.manageScopes"] } },
      channel: { service: "proxy" },
    };
    const create = (body: unknown, c: ContextType) =>
      // deno-lint-ignore no-explicit-any
      makeAction({ sendWelcomeEmail: async () => {} }).handle(body as any, c);

    it("refuse un rôle opérateur sans operator_id", async () => {
      await assertRejects(() => create({ ...params, operator_id: null }, registryCtx), InvalidParamsException);
    });

    it("refuse un rôle territoire sans territoire", async () => {
      const body = { ...params, role: "territory.admin", operator_id: null, territory_id: null, scopes: [] };
      await assertRejects(() => create(body, registryCtx), InvalidParamsException);
    });

    it("refuse un rôle territoire rattaché à un opérateur", async () => {
      const body = { ...params, role: "territory.admin", operator_id: 1, territory_id: 5 };
      await assertRejects(() => create(body, registryCtx), InvalidParamsException);
    });

    it("accepte un rôle territoire avec territory_id seul", async () => {
      const body = { ...params, role: "territory.admin", operator_id: null, territory_id: 5 };
      assert.deepStrictEqual((await create(body, registryCtx)).id, 7);
    });

    it("accepte un rôle territoire avec scopes", async () => {
      const body = { ...params, role: "territory.user", operator_id: null, scopes: [{ territory_id: 5 }] };
      assert.deepStrictEqual((await create(body, registryCtx)).id, 7);
    });

    it("accepte un rôle registry sans périmètre", async () => {
      const body = { ...params, role: "registry.admin", operator_id: null, territory_id: null };
      assert.deepStrictEqual((await create(body, registryCtx)).id, 7);
    });

    it("le périmètre de la session de l'appelant satisfait le contrôle", async () => {
      const territoryCtx: ContextType = {
        call: { user: { _id: 1, role: "territory.admin", permissions: [], territory_id: 5 } },
        channel: { service: "proxy" },
      };
      const body = { ...params, role: "territory.user", operator_id: 1, territory_id: null };
      assert.deepStrictEqual((await create(body, territoryCtx)).id, 7);
    });
  });
});
