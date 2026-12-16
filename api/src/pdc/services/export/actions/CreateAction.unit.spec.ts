import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import {
  type ContextType,
  ForbiddenException,
  InvalidParamsException,
  TooManyRequestsException,
} from "#/ilos/common/index.ts";
import { maxActivePerUser } from "../config/export.ts";
import { ExportParams } from "../models/ExportParams.ts";
import { CreateAction, exportEndLimit } from "./CreateAction.ts";

function setup(active: number, resolveResult: unknown = {}) {
  const created: unknown[] = [];
  const repository = {
    countActive: (_created_by: number) => Promise.resolve(active),
    create: (data: { created_by: number; target: string; params: ExportParams }) => {
      created.push(data);
      return Promise.resolve({ uuid: "u", target: data.target, status: "pending", params: data.params });
    },
  };
  const resolved: unknown[] = [];
  const territoryService = {
    resolve: (geo: unknown) => {
      resolved.push(geo);
      return Promise.resolve(resolveResult);
    },
    displaySelector: () => undefined,
  };
  // deno-lint-ignore no-explicit-any
  const action = new CreateAction(repository as any, territoryService as any);
  return { action, created, resolved };
}

const params = {
  tz: "Europe/Paris",
  start_at: new Date("2026-01-01"),
  end_at: new Date("2026-02-01"),
};
const context: ContextType = { call: { user: { _id: 42, role: "registry.admin" } }, channel: { service: "proxy" } };

describe("export: exports actifs par utilisateur", () => {
  it("crée l'export sous la borne", async () => {
    const { action, created } = setup(maxActivePerUser - 1);
    // deno-lint-ignore no-explicit-any
    await (action as any).handle(params, context);
    assert.deepStrictEqual(created.length, 1);
  });

  it("refuse l'export une fois la borne atteinte", async () => {
    const { action, created } = setup(maxActivePerUser);
    // deno-lint-ignore no-explicit-any
    await assertRejects(() => (action as any).handle(params, context), TooManyRequestsException);
    assert.deepStrictEqual(created.length, 0);
  });
});

describe("export: auteur", () => {
  it("l'auteur est l'utilisateur de la session, pas la valeur du corps", async () => {
    const { action, created } = setup(0);
    // deno-lint-ignore no-explicit-any
    await (action as any).handle({ ...params, created_by: 7 }, context);
    assert.deepStrictEqual((created[0] as { created_by: number }).created_by, 42);
  });

  it("refuse un appel sans session utilisateur", async () => {
    const { action, created } = setup(0);
    const bearer: ContextType = {
      call: { user: { role: "operator.application", operator_id: 3 } },
      channel: { service: "proxy" },
    };
    // deno-lint-ignore no-explicit-any
    await assertRejects(() => (action as any).handle({ ...params, created_by: 7 }, bearer), ForbiddenException);
    assert.deepStrictEqual(created.length, 0);
  });
});

describe("export: périmètre géographique", () => {
  const territoryContext: ContextType = {
    call: { user: { _id: 42, role: "territory.admin", territory_id: 5 } },
    channel: { service: "proxy" },
  };

  it("session avec territoire : la résolution ignore geo_selector et reçoit le territory_id de la session", async () => {
    for (const geo_selector of [{}, { com: ["75056"] }]) {
      const { action, resolved } = setup(0, { arr: ["75056"] });
      // deno-lint-ignore no-explicit-any
      await (action as any).handle({ ...params, territory_id: [5], geo_selector }, territoryContext);
      const geo = resolved[0] as { geo_selector?: unknown; territory_id: number[] };
      assert.deepStrictEqual(geo.geo_selector, undefined);
      assert.deepStrictEqual(geo.territory_id, [5]);
    }
  });

  it("session sans territoire : geo_selector est conservé", async () => {
    const { action, resolved } = setup(0);
    const geo_selector = { com: ["75056"] };
    // deno-lint-ignore no-explicit-any
    await (action as any).handle({ ...params, geo_selector }, context);
    assert.deepStrictEqual((resolved[0] as { geo_selector: unknown }).geo_selector, geo_selector);
  });
});

describe("export: dates stockées", () => {
  it("les bornes sont stockées en UTC, sans le décalage d'origine", async () => {
    const { action, created } = setup(0);
    // deno-lint-ignore no-explicit-any
    await (action as any).handle(
      { ...params, start_at: "2026-01-03T05:00:00+10:00", end_at: "2026-01-04T05:00:00+10:00" },
      context,
    );
    const stored = JSON.parse(JSON.stringify((created[0] as { params: ExportParams }).params.get()));
    assert.deepStrictEqual(stored.start_at, "2026-01-02T19:00:00.000Z");
    assert.deepStrictEqual(stored.end_at, "2026-01-03T19:00:00.000Z");
  });
});

describe("export: périmètre résolu vide", () => {
  const territoryContext: ContextType = {
    call: { user: { _id: 42, role: "territory.admin", territory_id: 5 } },
    channel: { service: "proxy" },
  };

  it("refuse l'export d'un territoire dont le sélecteur résolu est vide", async () => {
    for (const resolved of [{}, null, { com: [] }]) {
      const { action, created } = setup(0, resolved);
      await assertRejects(
        // deno-lint-ignore no-explicit-any
        () => (action as any).handle({ ...params, territory_id: [5] }, territoryContext),
        ForbiddenException,
      );
      assert.deepStrictEqual(created.length, 0);
    }
  });
});

describe("export: borne de fin", () => {
  // Dernier jour exporté = veille de la date UTC de end_at ; il doit rester au plus J-5.
  const limitIso = (now: string, tz = "Europe/Paris") => exportEndLimit(new Date(now), tz).toISOString();

  it("hiver, 00:30 à Paris (23:30Z la veille) : J est le jour de Paris", () => {
    // J = 2026-01-15 : fin acceptée jusqu'au 2026-01-11T23:59:59Z, refusée dès le 2026-01-12T00:00Z
    assert.deepStrictEqual(limitIso("2026-01-14T23:30:00Z"), "2026-01-12T00:00:00.000Z");
  });

  it("été, 00:30 à Paris (22:30Z la veille) : J est le jour de Paris", () => {
    // J = 2026-07-15
    assert.deepStrictEqual(limitIso("2026-07-14T22:30:00Z"), "2026-07-12T00:00:00.000Z");
  });

  it("milieu de journée : même borne", () => {
    assert.deepStrictEqual(limitIso("2026-01-15T12:00:00Z"), "2026-01-12T00:00:00.000Z");
    assert.deepStrictEqual(limitIso("2026-07-15T12:00:00Z"), "2026-07-12T00:00:00.000Z");
  });

  it("juste avant minuit à Paris : toujours le jour courant de Paris", () => {
    assert.deepStrictEqual(limitIso("2026-01-15T22:59:59Z"), "2026-01-12T00:00:00.000Z");
    assert.deepStrictEqual(limitIso("2026-01-15T23:00:00Z"), "2026-01-13T00:00:00.000Z");
  });

  it("400 sur un fuseau que le calcul ne sait pas traiter, sans écriture", async () => {
    const { action, created } = setup(0);
    // deno-lint-ignore no-explicit-any
    await assertRejects(() => (action as any).handle({ ...params, tz: "localtime" }, context), InvalidParamsException);
    assert.deepStrictEqual(created.length, 0);
  });

  it("suit le fuseau de la requête", () => {
    assert.deepStrictEqual(limitIso("2026-01-15T23:30:00Z", "UTC"), "2026-01-12T00:00:00.000Z");
  });

  it("refuse une fin au-delà de la borne et accepte la dernière valeur de l'interface", async () => {
    const { action } = setup(0);
    const limit = exportEndLimit(new Date(), "Europe/Paris");
    // deno-lint-ignore no-explicit-any
    const call = (end_at: Date) => (action as any).handle({ ...params, tz: "Europe/Paris", end_at }, context);
    await call(new Date(limit.getTime() - 1));
    await assertRejects(() => call(limit), InvalidParamsException);
  });
});
