import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { DeleteTerritoryActionV2 } from "./DeleteTerritoryActionV2.ts";

function setup(failSessions = false) {
  const calls: string[] = [];
  const territories = {
    delete: async (id: number) => {
      calls.push(`soft-delete:${id}`);
    },
  };
  const userScopes = { userIdsByTerritory: async () => [7, 8] };
  const sessions = {
    destroyByUsers: async (ids: number[]) => {
      if (failSessions) throw new Error("redis down");
      calls.push(`sessions:${ids}`);
      return ids.length;
    },
  };
  // deno-lint-ignore no-explicit-any
  const action = new DeleteTerritoryActionV2(territories as any, userScopes as any, sessions as any);
  return { calls, action };
}

describe("DeleteTerritoryActionV2", () => {
  it("closes the sessions of the attached accounts after the soft delete", async () => {
    const { calls, action } = setup();
    await action.handle({ id: 5 });
    assert.deepStrictEqual(calls, ["soft-delete:5", "sessions:7,8"]);
  });

  it("still succeeds when the sessions cannot be closed", async () => {
    const { calls, action } = setup(true);
    await action.handle({ id: 5 });
    assert.deepStrictEqual(calls, ["soft-delete:5"]);
  });

  it("does not touch sessions when the territory is not found", async () => {
    const territories = {
      delete: async () => {
        throw new Error("not found");
      },
    };
    // deno-lint-ignore no-explicit-any
    const failing = new DeleteTerritoryActionV2(territories as any, {} as any, {} as any);
    await assertRejects(() => failing.handle({ id: 5 }), Error, "not found");
  });
});
