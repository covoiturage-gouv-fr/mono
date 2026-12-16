import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { UserScopeRepository } from "@/pdc/services/auth/providers/UserScopeRepository.ts";
import { TerritoryRepositoryProviderInterfaceResolver } from "../../interfaces/TerritoryRepositoryProviderInterface.ts";
import { ListTerritoryActionV2 } from "./ListTerritoryActionV2.ts";

describe("ListTerritoryActionV2", () => {
  const setup = (scopes: Array<{ territory_id?: number; operator_id?: number; label: string }>) => {
    const calls: unknown[] = [];
    const territoryRepository = {
      list: async (params: unknown) => {
        calls.push(params);
        return { data: [], meta: { pagination: { offset: 0, limit: 100, total: 0 } } };
      },
    } as unknown as TerritoryRepositoryProviderInterfaceResolver;
    const userScopeRepository = { findByUser: async () => scopes } as unknown as UserScopeRepository;
    return { action: new ListTerritoryActionV2(territoryRepository, userScopeRepository), calls };
  };
  const as = (role: string, operator_id?: number) => ({
    channel: { service: "proxy" },
    call: { user: { _id: 7, role, operator_id } },
  });

  it("limits a territory account to all its attached territories", async () => {
    const { action, calls } = setup([{ territory_id: 3, label: "A" }, { territory_id: 9, label: "B" }]);
    await action.handle({ search: "a", limit: 10 }, as("territory.admin"));
    assert.deepStrictEqual(calls, [{ search: "a", limit: 10, territory_ids: [3, 9] }]);
  });

  it("restricts to an empty set when the account has no attachment", async () => {
    const { action, calls } = setup([]);
    await action.handle({}, as("territory.user"));
    assert.deepStrictEqual(calls, [{ territory_ids: [] }]);
  });

  it("ignores operator scopes of a territory account", async () => {
    const { action, calls } = setup([{ operator_id: 1, label: "Op" }, { territory_id: 4, label: "T" }]);
    await action.handle({}, as("territory.admin"));
    assert.deepStrictEqual(calls, [{ territory_ids: [4] }]);
  });

  it("does not trust a territory_ids sent by the caller", async () => {
    const { action, calls } = setup([{ territory_id: 3, label: "A" }]);
    await action.handle({ territory_ids: [1, 2] } as never, as("territory.admin"));
    assert.deepStrictEqual(calls, [{ territory_ids: [3] }]);
  });

  it("leaves registry.admin unrestricted", async () => {
    const { action, calls } = setup([{ territory_id: 3, label: "A" }]);
    await action.handle({ id: 5 }, as("registry.admin"));
    assert.deepStrictEqual(calls, [{ id: 5 }]);
  });

  it("scopes an operator account to the operator of its session", async () => {
    const { action, calls } = setup([]);
    await action.handle({ operator_id: 99 }, as("operator.admin", 12));
    assert.deepStrictEqual(calls, [{ operator_id: 12 }]);
  });

  it("restricts to an empty set an operator account without operator in session", async () => {
    const { action, calls } = setup([]);
    await action.handle({ operator_id: 99, search: "a" }, as("operator.user"));
    assert.deepStrictEqual(calls, [{ search: "a", territory_ids: [] }]);
  });
});
