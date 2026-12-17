import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import sql, { raw } from "#/lib/pg/sql.ts";
import {
  CarpoolAcquisitionStatusEnum,
  CarpoolAnomalyStatusEnum,
  CarpoolFraudStatusEnum,
} from "#/pdc/providers/carpool/interfaces/common.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import type { Id } from "../interfaces/index.ts";
import { insertableCarpool } from "../mocks/database/carpool.ts";
import { insertableAcquisitionStatus } from "../mocks/database/status.ts";
import { CarpoolRepository } from "./CarpoolRepository.ts";
import { CarpoolStatusRepository } from "./CarpoolStatusRepository.ts";

describe("CarpoolStatusRepository", () => {
  let repository: CarpoolStatusRepository;
  let carpoolRepository: CarpoolRepository;
  let db: DbContext;
  let carpool_id: Id;

  const { before, after } = makeDbBeforeAfter();

  beforeAll(async () => {
    db = await before();
    repository = new CarpoolStatusRepository(db.connection);
    carpoolRepository = new CarpoolRepository(db.connection);
    const carpool = await carpoolRepository.register(insertableCarpool);
    carpool_id = carpool._id;
  });

  afterAll(async () => {
    await after(db);
  });

  it("Should create acquisition status", async () => {
    const data = {
      ...insertableAcquisitionStatus,
      carpool_id: carpool_id,
    };

    await repository.saveAcquisitionStatus(data);
    const result = await db.connection.getClient().query(sql`
      SELECT * FROM ${raw(repository.table)}
      WHERE carpool_id = ${carpool_id}
    `);

    assert.deepStrictEqual(result.rows.pop()?.acquisition_status, data.status);
  });

  it("Should create acquisition term violation error", async () => {
    await repository.setTermsViolationErrorLabels(carpool_id, [
      "test",
      "test2",
    ]);
    const result = await db.connection.getClient().query(sql`
      SELECT * FROM ${raw(repository.termsViolationErrorLabelTable)}
      WHERE carpool_id = ${carpool_id}
    `);
    assert.deepStrictEqual(result.rows.pop()?.labels, ["test", "test2"]);
    await repository.setTermsViolationErrorLabels(carpool_id, []);
    const result2 = await db.connection.getClient().query(sql`
      SELECT * FROM ${raw(repository.termsViolationErrorLabelTable)}
      WHERE carpool_id = ${carpool_id}
    `);
    assert.deepStrictEqual(result2.rows.pop()?.labels, []);
  });

  it("Should get status", async () => {
    const result = await repository.getStatusByOperatorJourneyId(
      insertableCarpool.operator_id,
      insertableCarpool.operator_journey_id,
    );
    assert.deepStrictEqual<unknown>(result, {
      acquisition_status: CarpoolAcquisitionStatusEnum.Canceled,
      anomaly_status: CarpoolAnomalyStatusEnum.Pending,
      fraud_status: CarpoolFraudStatusEnum.Pending,
      created_at: result?.created_at,
      legacy_id: result?.legacy_id,
    });
  });

  it("Should return legacy_id as a string (journey_id of the API is a string)", async () => {
    const { rows: [row] } = await db.connection.getClient().query<{ legacy_id: string }>(sql`
      UPDATE ${raw(repository.carpoolTable)} SET legacy_id = 9007199254740993
      WHERE _id = ${carpool_id} RETURNING legacy_id::text
    `);
    const result = await repository.getStatusByOperatorJourneyId(
      insertableCarpool.operator_id,
      insertableCarpool.operator_journey_id,
    );
    assert.deepStrictEqual(row.legacy_id, "9007199254740993");
    assert.deepStrictEqual(result?.legacy_id, "9007199254740993");
  });

  it("Should list operator journey_id", async () => {
    const start = new Date(insertableCarpool.start_datetime.valueOf() - 1000);
    const end = new Date(insertableCarpool.start_datetime.valueOf() + 1000);
    const result = await repository.getOperatorJourneyIdByStatus({
      operator_id: insertableCarpool.operator_id,
      start,
      end,
      limit: 1,
      offset: 0,
      status: [
        {
          acquisition_status: CarpoolAcquisitionStatusEnum.Canceled,
        },
      ],
    });
    assert.deepStrictEqual(result, [{
      operator_journey_id: insertableCarpool.operator_journey_id,
    }]);
  });

  it("Should list operator journey_id in start_datetime order across pages", async () => {
    const base = insertableCarpool.start_datetime.valueOf() - 3_600_000;
    for (const [i, offset] of [[3, 2000], [1, 0], [2, 1000]]) {
      const carpool = await carpoolRepository.register({
        ...insertableCarpool,
        operator_journey_id: `journey_order_${i}`,
        start_datetime: new Date(base + offset),
        end_datetime: new Date(base + offset + 1000),
      });
      await repository.saveAcquisitionStatus({ ...insertableAcquisitionStatus, carpool_id: carpool._id });
    }
    const page = (offset: number) =>
      repository.getOperatorJourneyIdByStatus({
        operator_id: insertableCarpool.operator_id,
        start: new Date(base - 1000),
        end: new Date(base + 3000),
        limit: 2,
        offset,
        status: [{ acquisition_status: CarpoolAcquisitionStatusEnum.Canceled }],
      });
    assert.deepStrictEqual([...(await page(0)), ...(await page(2))], [
      { operator_journey_id: "journey_order_1" },
      { operator_journey_id: "journey_order_2" },
      { operator_journey_id: "journey_order_3" },
    ]);
  });
});
