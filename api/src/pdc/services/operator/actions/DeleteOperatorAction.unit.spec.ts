import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { DeleteOperatorAction } from "./DeleteOperatorAction.ts";

describe("DeleteOperatorAction (operator)", () => {
  it("deletes the operator's API keys before the soft delete", async () => {
    const calls: string[] = [];
    const repository = { delete: async (id: number) => void calls.push(`soft-delete:${id}`) };
    const audits: unknown[] = [];
    const dexClient = {
      deleteAllByOperator: async (id: number, audit: unknown) => {
        calls.push(`keys:${id}`);
        audits.push(audit);
      },
    };
    // deno-lint-ignore no-explicit-any
    const action = new DeleteOperatorAction(repository as any, dexClient as any);

    const context = { call: { user: { _id: 4, role: "registry.admin" } } } as never;

    assertEquals(await action.handle({ _id: 5 }, context), true);
    assertEquals(calls, ["keys:5", "soft-delete:5"]);
    assertEquals(audits, [{ actor: { user_id: 4, role: "registry.admin" }, reason: "operator_deleted" }]);
  });
});
