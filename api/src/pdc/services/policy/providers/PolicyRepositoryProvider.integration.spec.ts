import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import sql, { raw } from "../../../../lib/pg/sql.ts";
import { type DbContext, makeDbBeforeAfter } from "../../../providers/test/index.ts";

import { PolicyStatusEnum } from "../contracts/common/interfaces/PolicyInterface.ts";
import type { SerializedPolicyInterface } from "../interfaces/index.ts";
import { PolicyRepositoryProvider } from "./PolicyRepositoryProvider.ts";

describe("PolicyRepositoryProvider", () => {
  let repository: PolicyRepositoryProvider;
  let territory_id: number;
  let policy: SerializedPolicyInterface;
  let db: DbContext;

  function makePolicy(
    data: Partial<SerializedPolicyInterface> = {},
  ): Omit<SerializedPolicyInterface, "_id"> {
    const start_date = new Date();
    start_date.setDate(-7);
    const end_date = new Date();
    end_date.setDate(end_date.getDate() + 7);

    return {
      territory_id: 1,
      territory_selector: {},
      name: "policy",
      start_date,
      end_date,
      tz: "Europe/Paris",
      status: PolicyStatusEnum.DRAFT,
      handler: "Idfm",
      incentive_sum: 5000,
      max_amount: 10_000_000_00,
      ...data,
    };
  }
  const { before, after } = makeDbBeforeAfter();

  beforeAll(async () => {
    territory_id = 1;
    db = await before();
    repository = new PolicyRepositoryProvider(
      db.connection,
    );
    policy = { ...makePolicy(), _id: 0 };
    territory_id = 1;
  });

  afterAll(async () => {
    await after(db);
  });

  it("Should create policy", async () => {
    const { _id, ...policyData } = policy;
    const policyL = await repository.create(policyData);

    const { rows } = await db.connection.getClient().query<{ name: string; status: string }>(sql`
      SELECT * FROM ${raw(repository.table)} WHERE _id = ${policyL._id}
    `);

    assert.deepStrictEqual(rows.length, 1);
    assert.deepStrictEqual(rows[0].name, policyData.name);
    assert.deepStrictEqual(rows[0].status, "draft");
    policy._id = policyL._id;
  });

  it("Should find policy", async () => {
    const policyL = await repository.find(policy._id);
    assert.deepStrictEqual(policyL?.name, policy.name);
    assert.deepStrictEqual(policyL?.status, policy.status);
  });

  it("Should find policy by territory", async () => {
    const policyL = await repository.find(
      policy._id,
      territory_id,
    );
    assert.deepStrictEqual(policyL?.name, policy.name);
    assert.deepStrictEqual(policyL?.status, policy.status);
  });

  it("Should find policy where territory", async () => {
    const policies = await repository.findWhere({
      territory_id: territory_id,
    });
    assert(Array.isArray(policies));
    assert.deepStrictEqual(policies.length, 1);
    const policyL = policies.pop();
    assert.deepStrictEqual(policyL?.name, policy.name);
    assert.deepStrictEqual(policyL?.status, policy.status);
  });

  it("Should not find policy by territory", async () => {
    const policyL = await repository.find(policy._id, 2);
    assert.deepStrictEqual(policyL, undefined);
  });

  it("Should patch policy", async () => {
    const name = "Awesome policy";
    const policyL = await repository.patch({
      ...policy,
      name,
    });

    const { rows } = await db.connection.getClient().query<{ name: string }>(sql`
      SELECT * FROM ${raw(repository.table)} WHERE _id = ${policyL._id}
    `);

    assert.notDeepStrictEqual(policy.name, policyL.name);
    assert.deepStrictEqual(policyL.name, name);
    assert.deepStrictEqual(rows.length, 1);
    assert.deepStrictEqual(rows[0].name, name);
    policy.name = name;
  });

  it("syncIncentiveSum targets the latest updated meta when datetimes tie", async () => {
    const key = "max_amount_restriction.global.campaign.global";
    const { _id, ...policyData } = policy;
    const { _id: policyId } = await repository.create(policyData);
    for (const [value, updated_at] of [[5, "2026-09-01 00:00:00Z"], [6, "2026-09-02 00:00:00Z"]]) {
      await db.connection.getClient().query(sql`
        INSERT INTO policy.policy_metas (policy_id, key, value, datetime, updated_at)
        VALUES (${policyId}, ${key}, ${value}, '2026-09-01 00:00:00'::timestamp, ${updated_at}::timestamptz)
      `);
    }
    await repository.syncIncentiveSum(policyId);
    const { rows } = await db.connection.getClient().query<{ value: number }>(sql`
      SELECT value FROM policy.policy_metas WHERE policy_id = ${policyId} ORDER BY _id
    `);
    assert.deepStrictEqual(rows.map((r) => r.value), [5, 0]);
  });

  it("Should delete policy", async () => {
    await repository.delete(policy._id);

    const { rows } = await db.connection.getClient().query<{ deleted_at: Date | null }>(sql`
      SELECT deleted_at FROM ${raw(repository.table)} WHERE _id = ${policy._id}
    `);

    assert.deepStrictEqual(rows.length, 1);
    assert.notDeepStrictEqual(rows[0].deleted_at, null);
  });

  it("updateAllCampaignStatuses compares end_date to the injected clock", async () => {
    const end_date = new Date(Date.now() + 30 * 86_400_000);
    const created = await repository.create(makePolicy({ status: PolicyStatusEnum.ACTIVE, end_date }));
    const status = async () => {
      const { rows } = await db.connection.getClient().query<{ status: string }>(sql`
        SELECT status FROM ${raw(repository.table)} WHERE _id = ${created._id}
      `);
      return rows[0].status;
    };

    await repository.updateAllCampaignStatuses(new Date(end_date.getTime() - 86_400_000));
    assert.deepStrictEqual(await status(), PolicyStatusEnum.ACTIVE);
    await repository.updateAllCampaignStatuses();
    assert.deepStrictEqual(await status(), PolicyStatusEnum.ACTIVE);
    await repository.updateAllCampaignStatuses(new Date(end_date.getTime() + 86_400_000));
    assert.deepStrictEqual(await status(), PolicyStatusEnum.FINISHED);
  });
});
