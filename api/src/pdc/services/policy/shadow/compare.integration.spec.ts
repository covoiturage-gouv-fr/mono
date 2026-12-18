import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import type pg from "pg";
import sql from "#/lib/pg/sql.ts";
import { shadowSourcePool } from "#/pdc/providers/shadow/source.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import { compare } from "../commands/ShadowCompareCommand.ts";
import { dayWindows } from "./compare.ts";

describe("shadow:compare, base source contre base shadow", () => {
  const prodDb = makeDbBeforeAfter();
  const shadowDb = makeDbBeforeAfter();
  let prod: DbContext;
  let shadow: DbContext;
  let pool: pg.Pool;

  async function insert(db: DbContext, rows: Array<[number, string, string, number, string]>) {
    for (const [policy_id, journey, datetime, amount, status] of rows) {
      await db.connection.getClient().query(sql`
        INSERT INTO policy.incentives (policy_id, operator_id, operator_journey_id, datetime, amount, result, status, state)
        VALUES (${policy_id}, 1, ${journey}, ${datetime}, ${amount}, ${amount}, ${status}, 'regular')
      `);
    }
  }

  beforeAll(async () => {
    [prod, shadow] = await Promise.all([prodDb.before(), shadowDb.before()]);
    await insert(prod, [
      [1, "same", "2026-12-13T07:00:00Z", 100, "validated"],
      [1, "amount", "2026-12-13T08:00:00Z", 100, "validated"],
      [1, "status", "2026-12-14T08:00:00.123456Z", 100, "validated"],
      [1, "only-prod", "2026-12-14T09:00:00Z", 100, "validated"],
      [1, "outside", "2026-12-20T09:00:00Z", 100, "validated"],
    ]);
    await insert(shadow, [
      [1, "same", "2026-12-13T07:00:00Z", 100, "validated"],
      [1, "amount", "2026-12-13T08:00:00Z", 150, "validated"],
      [1, "status", "2026-12-14T08:00:00.123456Z", 100, "pending"],
      [2, "only-shadow", "2026-12-14T10:00:00Z", 30, "validated"],
    ]);
    pool = shadowSourcePool({
      SHADOW_SOURCE_POSTGRES_URL: prod.db.currentConnectionString,
      APP_POSTGRES_INSECURE: "true",
    });
  });

  afterAll(async () => {
    await pool?.end();
    await Promise.all([prodDb.after(prod), shadowDb.after(shadow)]);
  });

  it("écrit les écarts en CSV (0600) et compte par type", async () => {
    const out = join(mkdtempSync(join(tmpdir(), "shadow-compare-")), "diff.csv");
    const counts = await compare(
      pool,
      shadow.connection.getClient(),
      dayWindows("2026-12-13T00:00:00.000Z", "2026-12-15T00:00:00.000Z"),
      out,
    );

    assert.deepStrictEqual(counts, {
      compared: 5,
      matched: 1,
      missing_prod: 1,
      missing_shadow: 1,
      amount: 1,
      status: 1,
    });
    assert.deepStrictEqual(statSync(out).mode & 0o777, 0o600);
    assert.deepStrictEqual(readFileSync(out, "utf8").trim().split("\n"), [
      "operator_id,operator_journey_id,policy_id,start_datetime,prod_amount,shadow_amount,prod_status,shadow_status,diff_kind",
      "1,amount,1,2026-12-13T08:00:00.000000Z,100,150,validated,validated,amount",
      "1,only-prod,1,2026-12-14T09:00:00.000000Z,100,,validated,,missing_shadow",
      "1,status,1,2026-12-14T08:00:00.123456Z,100,100,validated,pending,status",
      "1,only-shadow,2,2026-12-14T10:00:00.000000Z,,30,,validated,missing_prod",
    ]);
  });
});
