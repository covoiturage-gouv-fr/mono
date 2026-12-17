import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { ForbiddenException, NotFoundException } from "#/ilos/common/index.ts";
import { UpdateOperatorAction } from "./UpdateOperatorAction.ts";

type Row = { id: number; name: string; siret: string };

function setup(opts: { current?: Row | null } = {}) {
  const current = opts.current === undefined ? { id: 3, name: "Op", siret: "11111111111111" } : opts.current;
  const updates: unknown[] = [];
  const repository = {
    getOperatorById: async () => current,
    updateOperator: async (data: unknown) => {
      updates.push(data);
      return { success: true, message: "ok" };
    },
  };
  // deno-lint-ignore no-explicit-any
  return { updates, action: new UpdateOperatorAction(repository as any) };
}

const registry = { call: { user: { permissions: ["registry.operator.update"] } } };
const own = { call: { user: { permissions: ["operator.operator.update"], operator_id: 3 } } };
const other = { call: { user: { permissions: ["operator.operator.update"], operator_id: 4 } } };

describe("UpdateOperatorAction (dashboard)", () => {
  it("lets an operator admin rename its operator with an unchanged SIRET", async () => {
    const { action, updates } = setup();
    // deno-lint-ignore no-explicit-any
    await action.handle({ id: 3, name: "Nouveau", siret: "11111111111111" }, own as any);
    assert.deepStrictEqual(updates, [{ id: 3, name: "Nouveau" }]);
  });

  it("refuses a SIRET change from an operator admin", async () => {
    const { action, updates } = setup();
    await assertRejects(
      // deno-lint-ignore no-explicit-any
      () => action.handle({ id: 3, name: "Op", siret: "22222222222222" }, own as any),
      ForbiddenException,
    );
    assert.deepStrictEqual(updates, []);
  });

  it("lets the registry change the SIRET", async () => {
    const { action, updates } = setup();
    // deno-lint-ignore no-explicit-any
    await action.handle({ id: 3, name: "Op", siret: "22222222222222" }, registry as any);
    assert.deepStrictEqual(updates, [{ id: 3, name: "Op", siret: "22222222222222" }]);
  });

  it("refuses another operator's admin", async () => {
    const { action } = setup();
    await assertRejects(
      // deno-lint-ignore no-explicit-any
      () => action.handle({ id: 3, name: "Op", siret: "11111111111111" }, other as any),
      ForbiddenException,
    );
  });

  it("refuses a deleted or unknown operator", async () => {
    const { action } = setup({ current: null });
    await assertRejects(
      // deno-lint-ignore no-explicit-any
      () => action.handle({ id: 3, name: "Op", siret: "11111111111111" }, registry as any),
      NotFoundException,
    );
  });

  it("lets the registry use a SIRET already held by another operator", async () => {
    const { action, updates } = setup();
    // deno-lint-ignore no-explicit-any
    await action.handle({ id: 3, name: "Op", siret: "33333333333333" }, registry as any);
    assert.deepStrictEqual(updates.length, 1);
  });
});
