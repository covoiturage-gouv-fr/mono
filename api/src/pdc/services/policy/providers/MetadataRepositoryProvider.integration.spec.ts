import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import sql, { raw } from "../../../../lib/pg/sql.ts";
import { type DbContext, makeDbBeforeAfter } from "../../../providers/test/dbMacro.ts";
import { MetadataRepositoryProvider } from "./MetadataRepositoryProvider.ts";

describe("MetadataRepositoryProvider", () => {
  let db: DbContext;
  let repository: MetadataRepositoryProvider;

  const { before, after } = makeDbBeforeAfter();

  beforeAll(async () => {
    db = await before();
    repository = new MetadataRepositoryProvider(db.connection);
  });

  afterAll(async () => {
    await after(db);
  });

  it("Should save meta", async () => {
    const data = [
      {
        policy_id: 1,
        key: "my_key",
        value: 0,
        datetime: new Date("2021-01-01"),
      },
      {
        policy_id: 1,
        key: "my_key_2",
        value: 500,
        datetime: new Date("2021-02-01"),
      },
      {
        policy_id: 1,
        key: "my_key",
        value: 100,
        datetime: new Date("2021-03-01"),
      },
      {
        policy_id: 1,
        key: "my_key",
        value: 200,
        datetime: new Date("2021-04-01"),
      },
      {
        policy_id: 1,
        key: "bigint_key",
        value: 2147483647, // int4 max
        datetime: new Date("2021-05-01"),
      },
      {
        policy_id: 1,
        key: "bigint_key",
        value: 2147483647 + 2147483647,
        datetime: new Date("2021-06-01"),
      },
    ];

    await repository.set(data);

    const { rows } = await db.connection.getClient().query(sql`
      SELECT policy_id, key, value, datetime
      FROM ${raw(repository.table)}
      WHERE policy_id = 1 ORDER BY datetime
    `);

    assert.deepStrictEqual(rows, data);
  });

  it("Should read meta", async () => {
    const result = await repository.get(1, ["my_key", "my_key_2", "bigint_key"]);
    assert.deepStrictEqual(result, [
      {
        policy_id: 1,
        key: "my_key",
        value: 200,
        datetime: new Date("2021-04-01"),
      },
      {
        policy_id: 1,
        key: "my_key_2",
        value: 500,
        datetime: new Date("2021-02-01"),
      },
      {
        policy_id: 1,
        key: "bigint_key",
        value: 2147483647 + 2147483647,
        datetime: new Date("2021-06-01"),
      },
    ]);
  });

  it("Should read meta in past", async () => {
    const result = await repository.get(
      1,
      ["my_key", "my_key_2"],
      new Date("2021-03-01"),
    );
    assert.deepStrictEqual(result, [
      {
        policy_id: 1,
        key: "my_key",
        value: 100,
        datetime: new Date("2021-03-01"),
      },
      {
        policy_id: 1,
        key: "my_key_2",
        value: 500,
        datetime: new Date("2021-02-01"),
      },
    ]);
  });

  it("Should not throw if key not found", async () => {
    const result = await repository.get(1, [
      "my_key",
      "my_key_2",
      "unknown_key",
    ], new Date("2021-01-01"));
    assert.deepStrictEqual(result, [
      {
        policy_id: 1,
        key: "my_key",
        value: 0,
        datetime: new Date("2021-01-01"),
      },
    ]);
  });

  it("Should read the last inserted row on equal datetime", async () => {
    const datetime = new Date("2020-06-01");
    await repository.set([
      { policy_id: 2, key: "tie", value: 1, datetime },
      { policy_id: 2, key: "tie", value: 2, datetime },
    ]);
    assert.deepStrictEqual(await repository.get(2, ["tie", "none"]), [{
      policy_id: 2,
      key: "tie",
      value: 2,
      datetime,
    }]);
    assert.deepStrictEqual(await repository.get(2, []), []);
  });

  it("Should delete meta", async () => {
    const data = [
      {
        policy_id: 1,
        key: "my_key",
        value: 0,
        datetime: new Date("2021-01-01"),
      },
      {
        policy_id: 1,
        key: "my_key_2",
        value: 500,
        datetime: new Date("2021-02-01"),
      },
    ];
    await repository.delete(1, new Date("2021-03-01"));
    const { rows } = await db.connection.getClient().query(sql`
      SELECT policy_id, key, value, datetime
      FROM ${raw(repository.table)}
      WHERE policy_id = 1 ORDER BY datetime
    `);
    assert.deepStrictEqual(rows, data);
  });
});
