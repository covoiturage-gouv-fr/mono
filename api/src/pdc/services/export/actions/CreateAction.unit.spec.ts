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
  const territoryService = {
    resolve: () => Promise.resolve({}),
    displaySelector: () => undefined,
  };
  // deno-lint-ignore no-explicit-any
  const action = new CreateAction(repository as any, territoryService as any);
  return { action, created };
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
