import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import type { ContextType } from "#/ilos/common/index.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql from "#/lib/pg/sql.ts";
import {
  assertHandler,
  type DbContext,
  type KernelContext,
  makeDbBeforeAfter,
  makeKernelBeforeAfter,
} from "#/pdc/providers/test/index.ts";
import { ExportServiceProvider as ExportSP } from "#/pdc/services/export/ExportServiceProvider.ts";
import { handlerConfig, type ResultInterface } from "../contracts/claim.contract.ts";

const { before: kernelBefore, after: kernelAfter } = makeKernelBeforeAfter(ExportSP);
const { before: denoDbBefore, after: denoDbAfter } = makeDbBeforeAfter();

describe("ClaimAction", () => {
  let db: DbContext;
  let kc: KernelContext;

  const workerContext: ContextType = {
    call: { user: { permissions: ["datalake.export.process"] } },
    channel: { service: "proxy" },
  };

  const params = {
    start_at: "2024-01-01T00:00:00+0100",
    end_at: "2024-02-01T00:00:00+0100",
    operator_id: [1],
    geo_selector: null,
  };

  async function seedPending(target: string): Promise<string> {
    const { rows } = await db.connection.getClient().query<{ uuid: string }>(sql`
      INSERT INTO export.exports (created_by, target, status, params)
      VALUES (1, ${target}, 'pending', ${JSON.stringify(params)}::json)
      RETURNING uuid
    `);
    return rows[0].uuid;
  }

  async function fetchByUuid(uuid: string): Promise<{ status: string } | undefined> {
    const { rows } = await db.connection.getClient().query<{ status: string }>(sql`
      SELECT status FROM export.exports WHERE uuid = ${uuid}
    `);
    return rows[0];
  }

  before(async () => {
    db = await denoDbBefore();
    kc = await kernelBefore();
    await kc.kernel.getContainer().get(PostgresConnection).down();
    kc.kernel.getContainer().rebind(PostgresConnection).toConstantValue(db.connection);
  });

  after(async () => {
    await kernelAfter(kc);
    await denoDbAfter(db);
  });

  it("claims the oldest pending export of the given target and marks it running", async () => {
    const uuid = await seedPending("operator");

    await assertHandler(
      kc,
      workerContext,
      handlerConfig,
      { targets: ["operator"] },
      async (response: ResultInterface) => {
        assert.deepStrictEqual(response !== null, true);
        assert.deepStrictEqual(response!.target, "operator");
        assert.deepStrictEqual(response!.uuid, uuid);

        const row = await fetchByUuid(response!.uuid);
        assert.deepStrictEqual(row?.status, "running");
      },
    );
  });

  it("returns null when no pending export matches", async () => {
    await assertHandler(
      kc,
      workerContext,
      handlerConfig,
      { targets: ["territory"] },
      async (response: ResultInterface) => {
        assert.deepStrictEqual(response, null);
      },
    );
  });
});
