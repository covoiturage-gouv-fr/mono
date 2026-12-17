import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import sql, { raw } from "#/lib/pg/sql.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";

import { IncentiveStateEnum, IncentiveStatusEnum } from "../interfaces/index.ts";
import { IncentiveRepositoryProvider } from "./IncentiveRepositoryProvider.ts";

describe("IncentiveRepositoryProvider", () => {
  let db: DbContext;
  let repository: IncentiveRepositoryProvider | undefined;
  const { before, after } = makeDbBeforeAfter();
  beforeAll(async () => {
    db = await before();
    repository = new IncentiveRepositoryProvider(
      db.connection,
    );
  });
  afterAll(async () => {
    repository = undefined;
    await after(db);
  });

  it("Should create many incentives", async () => {
    const incentives = [
      {
        _id: undefined,
        policy_id: 0,
        operator_id: 1,
        operator_journey_id: "operator_journey_id-1",
        datetime: new Date("2024-03-15"),
        statelessAmount: 0,
        statefulAmount: 0,
        status: IncentiveStatusEnum.Draft,
        state: IncentiveStateEnum.Regular,
        meta: [],
      },

      // same operator_id / operator_journey_id
      // -> should update the existing incentive
      {
        _id: undefined,
        policy_id: 0,
        operator_id: 1,
        operator_journey_id: "operator_journey_id-1",
        datetime: new Date("2024-03-15"),
        statelessAmount: 100,
        statefulAmount: 100,
        status: IncentiveStatusEnum.Draft,
        state: IncentiveStateEnum.Regular,
        meta: [],
      },
      {
        _id: undefined,
        policy_id: 0,
        operator_id: 1,
        operator_journey_id: "operator_journey_id-2",
        datetime: new Date("2024-03-16"),
        statelessAmount: 200,
        statefulAmount: 200,
        status: IncentiveStatusEnum.Draft,
        state: IncentiveStateEnum.Regular,
        meta: [
          {
            uuid: "uuid",
            key: "key",
          },
        ],
      },
    ];

    await repository?.createOrUpdateMany(incentives);

    type IncentiveRow = { operator_journey_id: string; result: number; state: string };
    const { rows: incentiveResults } = await db.connection.getClient().query<IncentiveRow>(sql`
      SELECT * FROM ${raw(repository!.incentivesTable)} WHERE policy_id = ${0}
    `);
    assert.deepStrictEqual(incentiveResults.length, 2);
    assert.deepStrictEqual(
      incentiveResults.find((i) => i.operator_journey_id === "operator_journey_id-1")?.result,
      100,
    );
    assert.deepStrictEqual(
      incentiveResults.find((i) => i.operator_journey_id === "operator_journey_id-2")?.result,
      200,
    );
  });

  it("Should update many incentives", async () => {
    const incentives = [
      // update
      {
        _id: undefined,
        policy_id: 0,
        operator_id: 1,
        operator_journey_id: "operator_journey_id-1",
        datetime: new Date("2024-03-15"),
        statelessAmount: 0,
        statefulAmount: 0,
        status: IncentiveStatusEnum.Draft,
        state: IncentiveStateEnum.Regular,
        meta: [
          {
            uuid: "uuid",
            key: "key",
          },
        ],
      },

      // update
      {
        _id: undefined,
        policy_id: 0,
        operator_id: 1,
        operator_journey_id: "operator_journey_id-2",
        datetime: new Date("2024-03-16"),
        statelessAmount: 500,
        statefulAmount: 500,
        status: IncentiveStatusEnum.Draft,
        state: IncentiveStateEnum.Regular,
        meta: [],
      },

      // create
      {
        _id: undefined,
        policy_id: 0,
        operator_id: 1,
        operator_journey_id: "operator_journey_id-3",
        datetime: new Date("2024-03-16"),
        statelessAmount: 100,
        statefulAmount: 100,
        status: IncentiveStatusEnum.Draft,
        state: IncentiveStateEnum.Regular,
        meta: [],
      },
    ];

    await repository?.createOrUpdateMany(incentives);

    type IncentiveRow = { operator_journey_id: string; result: number; state: string };
    const { rows: incentiveResults } = await db.connection.getClient().query<IncentiveRow>(sql`
      SELECT * FROM ${raw(repository!.incentivesTable)} WHERE policy_id = ${0}
    `);

    assert.deepStrictEqual(incentiveResults.length, 3);
    assert.deepStrictEqual(
      incentiveResults.find((i) => i.operator_journey_id === "operator_journey_id-1")?.result,
      0,
    );
    assert.deepStrictEqual(
      incentiveResults.find((i) => i.operator_journey_id === "operator_journey_id-1")?.state,
      "null",
    );
    assert.deepStrictEqual(
      incentiveResults.find((i) => i.operator_journey_id === "operator_journey_id-2")?.result,
      500,
    );
    assert.deepStrictEqual(
      incentiveResults.find((i) => i.operator_journey_id === "operator_journey_id-3")?.result,
      100,
    );
  });

  it("Should update many incentives amount", async () => {
    type IncentiveRow = { state: string };
    const { rows: incentives } = await db.connection.getClient().query<Record<string, unknown>>(sql`
      SELECT * FROM ${raw(repository!.incentivesTable)} WHERE policy_id = ${0}
    `);

    const data = incentives.map((i) => ({ ...i, statefulAmount: 0 }));
    await repository?.updateStatefulAmount(data as never);

    const { rows: incentiveResults } = await db.connection.getClient().query<IncentiveRow>(sql`
      SELECT * FROM ${raw(repository!.incentivesTable)} WHERE policy_id = ${0}
    `);

    assert.deepStrictEqual(incentiveResults.length, 3);
    assert.deepStrictEqual(
      incentiveResults.filter((i) => i.state === "null").length,
      3,
    );
  });

  describe("finalize window boundaries", () => {
    const policy_id = 9999;
    const to = new Date(Date.now() - 2 * 86_400_000);
    to.setUTCMinutes(0, 0, 0);
    const from = new Date(to.getTime() - 6 * 3_600_000);

    const draft = (operator_journey_id: string, datetime: Date) => ({
      _id: undefined,
      policy_id,
      operator_id: 1,
      operator_journey_id,
      datetime,
      statelessAmount: 100,
      statefulAmount: 100,
      status: IncentiveStatusEnum.Draft,
      state: IncentiveStateEnum.Regular,
      meta: [],
    });

    beforeAll(async () => {
      await repository!.createOrUpdateMany([
        draft("inside", new Date(to.getTime() - 60_000)),
        draft("boundary", to),
      ]);
    });

    afterAll(async () => {
      await db.connection.getClient().query(sql`
        DELETE FROM ${raw(repository!.incentivesTable)} WHERE policy_id = ${policy_id}
      `);
    });

    it("findDraftIncentive excludes the upper bound", async () => {
      const ids: string[] = [];
      for await (const rows of repository!.findDraftIncentive(to, 100, from)) {
        ids.push(...rows.filter((r) => r.policy_id === policy_id).map((r) => r.operator_journey_id));
      }
      assert.deepStrictEqual(ids, ["inside"]);
    });

    it("latestDraft starts from orphan pending incentives", async () => {
      await db.connection.getClient().query(sql`
        UPDATE ${raw(repository!.incentivesTable)}
        SET status = ${IncentiveStatusEnum.Pending}::policy.incentive_status_enum
        WHERE policy_id = ${policy_id} AND operator_journey_id = 'inside'
      `);
      const { rows: [inside] } = await db.connection.getClient().query<{ datetime: Date }>(sql`
        SELECT datetime FROM ${raw(repository!.incentivesTable)}
        WHERE policy_id = ${policy_id} AND operator_journey_id = 'inside'
      `);
      assert.deepStrictEqual((await repository!.latestDraft())?.getTime(), inside.datetime.getTime());
    });
  });
});
