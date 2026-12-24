import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, beforeEach, describe, it } from "node:test";
import { assertRejects } from "../../../../lib/test/assert.ts";
import sql from "../../../../lib/pg/sql.ts";
import { type DbContext, makeDbBeforeAfter } from "../../../providers/test/dbMacro.ts";
import { MetadataCompactionProvider } from "./MetadataCompactionProvider.ts";
import { MetadataRepositoryProvider } from "./MetadataRepositoryProvider.ts";

interface Row {
  policy_id?: number;
  key: string;
  value: number;
  datetime: string | null;
  updated_at?: string;
}

describe("MetadataCompactionProvider", () => {
  let db: DbContext;
  let compaction: MetadataCompactionProvider;
  let repository: MetadataRepositoryProvider;
  const { before, after } = makeDbBeforeAfter();
  const BEFORE = "2026-10-10";

  beforeAll(async () => {
    db = await before();
    compaction = new MetadataCompactionProvider(db.connection);
    repository = new MetadataRepositoryProvider(db.connection);
  });

  afterAll(async () => {
    await after(db);
  });

  beforeEach(async () => {
    await db.connection.getClient().query(sql`TRUNCATE policy.policy_metas`);
  });

  const insert = async (rows: Row[]) => {
    for (const r of rows) {
      await db.connection.getClient().query(sql`
        INSERT INTO policy.policy_metas (policy_id, key, value, datetime, updated_at)
        VALUES (${r.policy_id ?? 1}, ${r.key}, ${r.value}, ${r.datetime}::timestamp, ${
        r.updated_at ?? r.datetime
      }::timestamptz)
      `);
    }
  };

  const values = async (policyId = 1): Promise<Record<string, number[]>> => {
    const { rows } = await db.connection.getClient().query<{ key: string; value: string }>(sql`
      SELECT key, value FROM policy.policy_metas WHERE policy_id = ${policyId}
      ORDER BY key, datetime, updated_at, _id
    `);
    const out: Record<string, number[]> = {};
    for (const r of rows) (out[r.key] ??= []).push(Number(r.value));
    return out;
  };

  it("removes exact duplicates, keeps the most recent insert", async () => {
    await insert([
      { key: "k.global.month.9-2026", value: 1, datetime: "2026-09-01 00:00:00", updated_at: "2026-09-01 06:00:00Z" },
      { key: "k.global.month.9-2026", value: 2, datetime: "2026-09-01 00:00:00", updated_at: "2026-09-01 12:00:00Z" },
      { key: "k.global.month.9-2026", value: 9, datetime: "2026-09-20 00:00:00" },
    ]);
    assert.deepStrictEqual(await compaction.compact(1, BEFORE), 1);
    assert.deepStrictEqual(await values(), { "k.global.month.9-2026": [2, 9] });
  });

  it("keeps only the last version of each day", async () => {
    await insert([
      { key: "k.global.campaign.global", value: 1, datetime: "2026-09-01 00:00:00" },
      { key: "k.global.campaign.global", value: 2, datetime: "2026-09-01 06:00:00" },
      { key: "k.global.campaign.global", value: 3, datetime: "2026-09-01 18:00:00" },
      { key: "k.global.campaign.global", value: 4, datetime: "2026-09-02 06:00:00" },
      { key: "k.global.campaign.global", value: 5, datetime: "2026-09-03 06:00:00" },
      { key: "k.global.campaign.global", value: 6, datetime: "2026-09-03 12:00:00" },
    ]);
    assert.deepStrictEqual(await compaction.compact(1, BEFORE), 3);
    assert.deepStrictEqual(await values(), { "k.global.campaign.global": [3, 4, 6] });
  });

  it("reduces a closed day key to its latest row", async () => {
    await insert([
      { key: "k.global.day.1-8-2026", value: 1, datetime: "2026-09-01 00:00:00" },
      { key: "k.global.day.1-8-2026", value: 2, datetime: "2026-09-02 00:00:00" },
      { key: "k.global.day.1-8-2026", value: 3, datetime: "2026-09-03 00:00:00" },
    ]);
    assert.deepStrictEqual(await compaction.compact(1, BEFORE), 2);
    assert.deepStrictEqual(await values(), { "k.global.day.1-8-2026": [3] });
  });

  it("keeps the rows of a day key which is not closed yet", async () => {
    await insert([
      { key: "k.global.day.10-9-2026", value: 1, datetime: "2026-10-08 00:00:00" },
      { key: "k.global.day.10-9-2026", value: 2, datetime: "2026-10-09 06:00:00" },
      { key: "k.global.day.9-9-2026", value: 1, datetime: "2026-10-08 00:00:00" },
      { key: "k.global.day.9-9-2026", value: 2, datetime: "2026-10-09 06:00:00" },
    ]);
    await compaction.compact(1, BEFORE);
    assert.deepStrictEqual(await values(), { "k.global.day.10-9-2026": [1, 2], "k.global.day.9-9-2026": [2] });
  });

  it("reads the period after the last .day. when the scope contains dots", async () => {
    const key = "max_passenger_restriction.12.trip.day.1.day.3-8-2026";
    await insert([
      { key, value: 1, datetime: "2026-09-01 00:00:00" },
      { key, value: 2, datetime: "2026-09-02 00:00:00" },
      { key, value: 3, datetime: "2026-09-03 00:00:00" },
    ]);
    await compaction.compact(1, BEFORE);
    assert.deepStrictEqual(await values(), { [key]: [3] });
  });

  it("keeps the dated row of a closed day key when a NULL datetime row exists", async () => {
    const key = "k.global.day.1-8-2026";
    await insert([
      { key, value: 1, datetime: null, updated_at: "2026-09-01 00:00:00Z" },
      { key, value: 2, datetime: "2026-09-02 00:00:00" },
    ]);
    await compaction.compact(1, BEFORE);
    assert.deepStrictEqual(await values(), { [key]: [2, 1] });
  });

  it("never deletes the latest row of a key, even before the bound", async () => {
    await insert([
      { key: "a.global.campaign.global", value: 1, datetime: "2026-01-01 00:00:00" },
      { key: "a.global.campaign.global", value: 2, datetime: "2026-01-01 12:00:00" },
      { key: "b.global.day.1-0-2026", value: 7, datetime: "2026-01-01 00:00:00" },
    ]);
    await compaction.compact(1, BEFORE);
    assert.deepStrictEqual(await values(), { "a.global.campaign.global": [2], "b.global.day.1-0-2026": [7] });
  });

  it("does not touch rows on or after the bound", async () => {
    await insert([
      { key: "a.global.campaign.global", value: 1, datetime: "2026-10-10 00:00:00" },
      { key: "a.global.campaign.global", value: 2, datetime: "2026-10-10 06:00:00" },
      { key: "a.global.campaign.global", value: 3, datetime: "2026-10-11 06:00:00" },
    ]);
    assert.deepStrictEqual(await compaction.compact(1, BEFORE), 0);
    assert.deepStrictEqual(await values(), { "a.global.campaign.global": [1, 2, 3] });
  });

  it("only compacts the given policy", async () => {
    const rows = [
      { key: "a.global.campaign.global", value: 1, datetime: "2026-09-01 00:00:00" },
      { key: "a.global.campaign.global", value: 2, datetime: "2026-09-01 06:00:00" },
    ];
    await insert([...rows, ...rows.map((r) => ({ ...r, policy_id: 2 }))]);
    await compaction.compact(1, BEFORE);
    assert.deepStrictEqual(await values(1), { "a.global.campaign.global": [2] });
    assert.deepStrictEqual(await values(2), { "a.global.campaign.global": [1, 2] });
  });

  it("dry-run counts without deleting", async () => {
    await insert([
      { key: "a.global.campaign.global", value: 1, datetime: "2026-09-01 00:00:00" },
      { key: "a.global.campaign.global", value: 2, datetime: "2026-09-01 06:00:00" },
    ]);
    assert.deepStrictEqual(await compaction.compact(1, BEFORE, { dryRun: true }), 1);
    assert.deepStrictEqual(await values(), { "a.global.campaign.global": [1, 2] });
  });

  it("works across several key batches", async () => {
    const rows: Row[] = [];
    for (let i = 0; i < 5; i++) {
      rows.push({ key: `k${i}.global.campaign.global`, value: 1, datetime: "2026-09-01 00:00:00" });
      rows.push({ key: `k${i}.global.campaign.global`, value: 2, datetime: "2026-09-01 06:00:00" });
    }
    await insert(rows);
    assert.deepStrictEqual(await compaction.compact(1, BEFORE, { batchSize: 2 }), 5);
  });

  const manyRows = async () => {
    const rows: Row[] = [];
    for (let i = 0; i < 3; i++) {
      for (let h = 0; h < 3; h++) {
        rows.push({ key: `k${i}.global.campaign.global`, value: h, datetime: `2026-09-0${h + 1} 06:00:00` });
        rows.push({ key: `k${i}.global.campaign.global`, value: h + 10, datetime: `2026-09-0${h + 1} 12:00:00` });
      }
      rows.push({ key: `d${i}.global.day.1-8-2026`, value: 1, datetime: "2026-09-01 00:00:00" });
      rows.push({ key: `d${i}.global.day.1-8-2026`, value: 2, datetime: "2026-09-02 00:00:00" });
    }
    await insert(rows);
  };

  it("bounds rows per DELETE with the same result and total as the default", async () => {
    await manyRows();
    const expected = await (async () => {
      const total = await compaction.compact(1, BEFORE);
      return { total, kept: await values() };
    })();
    // 12 obsolete rows: multiple of 1, 2 and 4, not of 5
    assert.deepStrictEqual(expected.total, 12);
    for (const maxRows of [1, 2, 4, 5]) {
      await db.connection.getClient().query(sql`TRUNCATE policy.policy_metas`);
      await manyRows();
      assert.deepStrictEqual(await compaction.compact(1, BEFORE, { maxRows, batchSize: 2 }), expected.total);
      assert.deepStrictEqual(await values(), expected.kept);
    }
  });

  it("deletes at most maxRows rows per DELETE", async () => {
    const deletedPerQuery: number[] = [];
    const client = db.connection.getClient();
    const spy = {
      getClient: () => ({
        query: async (q: { text: string }) => {
          const result = await client.query<{ n: number }>(q as never);
          if (/DELETE FROM/.test(q.text)) deletedPerQuery.push(result.rows[0].n);
          return result;
        },
      }),
    } as unknown as typeof db.connection;
    await manyRows();
    assert.deepStrictEqual(
      await new MetadataCompactionProvider(spy).compact(1, BEFORE, { maxRows: 5, batchSize: 100 }),
      12,
    );
    assert.ok(deletedPerQuery.length >= 3, `expected several DELETE, got ${deletedPerQuery}`);
    assert.ok(deletedPerQuery.every((n) => n <= 5), `DELETE over maxRows: ${deletedPerQuery}`);
  });

  it("refuses maxRows < 1", async () => {
    await manyRows();
    for (const maxRows of [0, -1]) {
      await assertRejects(() => compaction.compact(1, BEFORE, { maxRows }));
    }
  });

  it("dry-run is not bounded by maxRows", async () => {
    await manyRows();
    assert.deepStrictEqual(await compaction.compact(1, BEFORE, { dryRun: true, maxRows: 1 }), 12);
  });

  it("lists policies having metas", async () => {
    await insert([
      { policy_id: 3, key: "a", value: 1, datetime: "2026-09-01 00:00:00" },
      { policy_id: 2, key: "a", value: 1, datetime: "2026-09-01 00:00:00" },
    ]);
    assert.deepStrictEqual(await compaction.listPolicyIds(), [2, 3]);
  });

  it("keeps reads identical at day start and at the bound", async () => {
    const key = "a.global.campaign.global";
    const key2 = "b.global.day.1-8-2026";
    await insert([
      { key, value: 1, datetime: "2026-09-01 00:00:00" },
      { key, value: 2, datetime: "2026-09-01 12:00:00" },
      { key, value: 3, datetime: "2026-09-02 06:00:00" },
      { key, value: 4, datetime: "2026-09-02 18:00:00" },
      { key, value: 5, datetime: "2026-10-12 00:00:00" },
      { key: key2, value: 1, datetime: "2026-09-01 00:00:00" },
      { key: key2, value: 2, datetime: "2026-09-02 00:00:00" },
    ]);
    const dates = ["2026-09-02", "2026-09-03", "2026-10-10"].map((d) => new Date(d));
    const read = async () => {
      const out = [];
      for (const d of dates) out.push(await repository.get(1, [key, key2], d));
      return out;
    };
    const previous = await read();
    await compaction.compact(1, BEFORE);
    assert.deepStrictEqual(await read(), previous);
  });
});
