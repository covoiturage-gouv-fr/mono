import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";

import sql from "#/lib/pg/sql.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/dbMacro.ts";

import { HonorRepositoryProvider } from "./HonorRepositoryProvider.ts";

type Row = { _id: number; type: string; employer: string };

describe("HonorRepositoryProvider", () => {
  let db: DbContext;
  let repository: HonorRepositoryProvider;
  const { before, after } = makeDbBeforeAfter();

  beforeAll(async () => {
    db = await before();
    repository = new HonorRepositoryProvider(db.connection);
  });

  afterAll(async () => {
    await after(db);
  });

  it("save inserts a row that round-trips type and employer", async () => {
    await repository.save("public", "ACME");

    const { rows } = await db.connection.getClient().query<Row>(sql`
      SELECT _id, type, employer
      FROM honor.tracking
      WHERE employer = 'ACME'
      ORDER BY _id DESC
      LIMIT 1
    `);

    assert.deepStrictEqual(rows.length, 1);
    assert.deepStrictEqual(rows[0].type, "public");
    assert.deepStrictEqual(rows[0].employer, "ACME");
    assert.deepStrictEqual(typeof rows[0]._id, "number");
  });

  it("save accepts the limited type and an empty employer", async () => {
    await repository.save("limited", "");

    const { rows } = await db.connection.getClient().query<Row>(sql`
      SELECT _id, type, employer
      FROM honor.tracking
      WHERE type = 'limited' AND employer = ''
      ORDER BY _id DESC
      LIMIT 1
    `);

    assert.deepStrictEqual(rows.length, 1);
    assert.deepStrictEqual(rows[0].type, "limited");
    assert.deepStrictEqual(rows[0].employer, "");
  });

  it("save allocates distinct _ids for repeated inserts", async () => {
    await repository.save("public", "ID-A");
    await repository.save("public", "ID-B");

    const { rows } = await db.connection.getClient().query<Row>(sql`
      SELECT _id, employer
      FROM honor.tracking
      WHERE employer IN ('ID-A', 'ID-B')
      ORDER BY _id
    `);

    assert.deepStrictEqual(rows.length, 2);
    assert.deepStrictEqual(rows[0]._id !== rows[1]._id, true);
  });

  it("stats returns empty datasets when no rows match", async () => {
    await db.connection.getClient().query(sql`TRUNCATE honor.tracking RESTART IDENTITY`);

    const result = await repository.stats({});

    assert.deepStrictEqual(result.labels, []);
    assert.deepStrictEqual(result.count, { total: 0, public: 0, limited: 0 });
    assert.deepStrictEqual(result.datasets.length, 2);
    assert.deepStrictEqual(result.datasets[0].label, "Public");
    assert.deepStrictEqual(result.datasets[0].data, []);
    assert.deepStrictEqual(result.datasets[1].label, "Limited");
    assert.deepStrictEqual(result.datasets[1].data, []);
  });

  it("stats buckets rows per created_at day and per type", async () => {
    await db.connection.getClient().query(sql`TRUNCATE honor.tracking RESTART IDENTITY`);
    await db.connection.getClient().query(sql`
      INSERT INTO honor.tracking (created_at, type, employer) VALUES
        ('2024-01-01T08:00:00Z', 'public',  'A'),
        ('2024-01-01T09:00:00Z', 'public',  'B'),
        ('2024-01-01T10:00:00Z', 'limited', 'C'),
        ('2024-01-02T08:00:00Z', 'limited', 'D')
    `);

    const result = await repository.stats({});

    assert.deepStrictEqual(result.labels, ["2024-01-01", "2024-01-02"]);
    assert.deepStrictEqual(result.datasets[0].data, [2, 0]);
    assert.deepStrictEqual(result.datasets[1].data, [1, 1]);
    assert.deepStrictEqual(result.count, { total: 4, public: 2, limited: 2 });
  });
});
