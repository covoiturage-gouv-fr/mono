import { assertEquals, assertRejects } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { ContextType, ForbiddenException, TooManyRequestsException } from "@/ilos/common/index.ts";
import { maxActivePerUser } from "../config/export.ts";
import { ExportParams } from "../models/ExportParams.ts";
import { CreateAction } from "./CreateAction.ts";

function setup(active: number) {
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
      return Promise.resolve({});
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
    assertEquals(created.length, 1);
  });

  it("refuse l'export une fois la borne atteinte", async () => {
    const { action, created } = setup(maxActivePerUser);
    // deno-lint-ignore no-explicit-any
    await assertRejects(() => (action as any).handle(params, context), TooManyRequestsException);
    assertEquals(created.length, 0);
  });
});

describe("export: auteur", () => {
  it("l'auteur est l'utilisateur de la session, pas la valeur du corps", async () => {
    const { action, created } = setup(0);
    // deno-lint-ignore no-explicit-any
    await (action as any).handle({ ...params, created_by: 7 }, context);
    assertEquals((created[0] as { created_by: number }).created_by, 42);
  });

  it("refuse un appel sans session utilisateur", async () => {
    const { action, created } = setup(0);
    const bearer: ContextType = {
      call: { user: { role: "operator.application", operator_id: 3 } },
      channel: { service: "proxy" },
    };
    // deno-lint-ignore no-explicit-any
    await assertRejects(() => (action as any).handle({ ...params, created_by: 7 }, bearer), ForbiddenException);
    assertEquals(created.length, 0);
  });
});

describe("export: périmètre géographique", () => {
  const territoryContext: ContextType = {
    call: { user: { _id: 42, role: "territory.admin", territory_id: 5 } },
    channel: { service: "proxy" },
  };

  it("session avec territoire : la résolution ignore geo_selector et reçoit le territory_id de la session", async () => {
    for (const geo_selector of [{}, { com: ["75056"] }]) {
      const { action, resolved } = setup(0);
      // deno-lint-ignore no-explicit-any
      await (action as any).handle({ ...params, territory_id: [5], geo_selector }, territoryContext);
      const geo = resolved[0] as { geo_selector?: unknown; territory_id: number[] };
      assertEquals(geo.geo_selector, undefined);
      assertEquals(geo.territory_id, [5]);
    }
  });

  it("session sans territoire : geo_selector est conservé", async () => {
    const { action, resolved } = setup(0);
    const geo_selector = { com: ["75056"] };
    // deno-lint-ignore no-explicit-any
    await (action as any).handle({ ...params, geo_selector }, context);
    assertEquals((resolved[0] as { geo_selector: unknown }).geo_selector, geo_selector);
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
    assertEquals(stored.start_at, "2026-01-02T19:00:00.000Z");
    assertEquals(stored.end_at, "2026-01-03T19:00:00.000Z");
  });
});
