import { assertEquals, assertRejects } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { DeleteOperatorAction } from "./DeleteOperatorAction.ts";

const context = { call: { user: { _id: 4, role: "registry.admin" } } } as never;

function setup(failDex = false, failSessions = false) {
  const calls: string[] = [];
  const audits: unknown[] = [];
  const repository = {
    deleteOperator: async ({ id }: { id: number }) => {
      calls.push(`soft-delete:${id}`);
      return { success: true, message: `Operator ${id} deleted` };
    },
  };
  const dexClient = {
    deleteAllByOperator: async (id: number, audit: unknown) => {
      if (failDex) throw new Error("dex down");
      calls.push(`keys:${id}`);
      audits.push(audit);
    },
  };
  const userScopes = { userIdsByOperator: async () => [7, 8] };
  const sessions = {
    destroyByUsers: async (ids: number[]) => {
      if (failSessions) throw new Error("redis down");
      calls.push(`sessions:${ids}`);
      return ids.length;
    },
  };
  // deno-lint-ignore no-explicit-any
  const action = new DeleteOperatorAction(repository as any, dexClient as any, userScopes as any, sessions as any);
  return { calls, audits, action };
}

describe("DeleteOperatorAction (dashboard)", () => {
  it("deletes the operator's API keys before the soft delete", async () => {
    const { calls, audits, action } = setup();
    await action.handle({ id: 3 }, context);
    assertEquals(calls, ["keys:3", "soft-delete:3", "sessions:7,8"]);
    assertEquals(audits, [{ actor: { user_id: 4, role: "registry.admin" }, reason: "operator_deleted" }]);
  });

  it("keeps the operator when its keys cannot be deleted", async () => {
    const { calls, action } = setup(true);
    await assertRejects(() => action.handle({ id: 3 }, context), Error, "dex down");
    assertEquals(calls, []);
  });

  it("still succeeds when the sessions cannot be closed", async () => {
    const { action } = setup(false, true);
    assertEquals((await action.handle({ id: 3 }, context)).success, true);
  });
});
