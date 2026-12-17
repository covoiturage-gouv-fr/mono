import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { assertInstanceOf, assertRejects, assertThrows } from "#/lib/test/assert.ts";
import { setEnv } from "../../lib/env/index.ts";
import sql, { raw } from "../../lib/pg/sql.ts";
import pg from "pg";
import type { Sql } from "../../lib/pg/sql.ts";
import { cursor as openCursor, queryWithTimeout } from "./pgHelpers.ts";
import { PostgresConnection } from "./PostgresConnection.ts";

// Rows of every statement: the native pg API returns one result per statement of a multi-statement text.
async function query<T extends pg.QueryResultRow = pg.QueryResultRow>(
  c: PostgresConnection,
  s: Sql,
  rowMode?: "array",
): Promise<T[]> {
  const r = await c.getClient().query<T>(
    { text: s.text, values: s.values.length ? s.values : undefined, rowMode } as pg.QueryConfig,
  );
  return (Array.isArray(r) ? r : [r]).flatMap((x) => x.rows);
}
const timed = async <T extends pg.QueryResultRow = pg.QueryResultRow>(c: PostgresConnection, s: Sql, ms: number) =>
  (await queryWithTimeout<T>(c.getClient(), s, ms)).rows;
const queryArray = <T>(c: PostgresConnection, s: Sql) => query<pg.QueryResultRow>(c, s, "array") as Promise<T[]>;

// Driver-agnostic helpers: @db/postgres exposed `fields.code`, node-postgres exposes `code`.
type PgErr = { code?: string; constraint?: string; fields?: { code?: string; constraint?: string } };
const sqlState = (e: unknown) => (e as PgErr).code ?? (e as PgErr).fields?.code;
const constraint = (e: unknown) => (e as PgErr).constraint ?? (e as PgErr).fields?.constraint;

function connect(poolSize: number): PostgresConnection {
  setEnv("APP_POSTGRES_INSECURE", "true");
  setEnv("APP_POSTGRES_POOL_SIZE", String(poolSize));
  const connection = new PostgresConnection();
  setEnv("APP_POSTGRES_POOL_SIZE");
  return connection;
}

// Fails instead of hanging when a connection was not released to the pool.
async function within<T>(promise: Promise<T>, ms = 3000): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timeout after ${ms}ms (client not released?)`)), ms);
  });
  try {
    return await Promise.race([promise, timeout]);
  } finally {
    clearTimeout(timer);
  }
}

describe("PostgresConnection - characterization: type decoding", () => {
  const connection = connect(1);
  before(() => connection.up());
  after(() => connection.down());

  const one = async <T extends pg.QueryResultRow = pg.QueryResultRow>(statement: ReturnType<typeof sql>): Promise<T> =>
    (await query<T>(connection, statement))[0];

  it("integers: int2/int4/int8 are numbers", async () => {
    const r = await one(
      sql`SELECT 3::int2 a, 4::int4 b, 5::int8 c, (-9007199254740991)::int8 d, 9007199254740991::int8 e`,
    );
    assert.deepStrictEqual(r, { a: 3, b: 4, c: 5, d: -9007199254740991, e: 9007199254740991 });
  });

  it("numeric and floats are numbers", async () => {
    const r = await one(
      sql`SELECT 1.5::numeric a, 12345678.90::numeric b, 1.5::float4 c, 2.25::float8 d, (-0.1)::numeric e`,
    );
    assert.deepStrictEqual(r, { a: 1.5, b: 12345678.9, c: 1.5, d: 2.25, e: -0.1 });
  });

  it("count/sum/avg/max aggregates are numbers", async () => {
    const r = await one(sql`
      SELECT count(*) c, sum(x) s, avg(x) a, sum(x::int8) s8, sum(x::numeric) sn, sum(x::float8) sf, max(x) m
      FROM generate_series(1, 4) x
    `);
    assert.deepStrictEqual(r, { c: 4, s: 10, a: 2.5, s8: 10, sn: 10, sf: 10, m: 4 });
    assert.deepStrictEqual(JSON.stringify(r), '{"c":4,"s":10,"a":2.5,"s8":10,"sn":10,"sf":10,"m":4}');
  });

  it("arrays of numbers: int2[]/int4[]/int8[]/numeric[]/float4[]/float8[]", async () => {
    const r = await one(sql`
      SELECT ARRAY[1,2]::int2[] a, ARRAY[1,2]::int4[] b, ARRAY[1,2]::int8[] c,
             ARRAY[1.5,2]::numeric[] d, ARRAY[1.5,2]::float4[] e, ARRAY[1.5,2]::float8[] f
    `);
    assert.deepStrictEqual(r, { a: [1, 2], b: [1, 2], c: [1, 2], d: [1.5, 2], e: [1.5, 2], f: [1.5, 2] });
  });

  it("int8 array aggregate (array_agg of bigint) is serialisable", async () => {
    const r = await one<{ ids: number[] }>(sql`SELECT array_agg(x::int8 ORDER BY x) ids FROM generate_series(1, 3) x`);
    assert.deepStrictEqual(r.ids, [1, 2, 3]);
    assert.deepStrictEqual(JSON.stringify(r), '{"ids":[1,2,3]}');
  });

  it("date is midnight UTC (process TZ=UTC)", async () => {
    const r = await one<{ d: Date; a: Date[] }>(sql`SELECT '2024-03-05'::date d, ARRAY['2024-03-05'::date] a`);
    assert.deepStrictEqual(r.d.toISOString(), "2024-03-05T00:00:00.000Z");
    assert.deepStrictEqual(r.a.map((d) => d.toISOString()), ["2024-03-05T00:00:00.000Z"]);
  });

  it("timestamptz and timestamp are Dates at the right instant", async () => {
    const r = await one<{ a: Date; b: Date; c: Date; d: Date[] }>(sql`
      SELECT '2024-12-31 23:30:00+00'::timestamptz a,
             '2025-01-01 02:30:00+02'::timestamptz b,
             '2024-12-31 23:30:00'::timestamp c,
             ARRAY['2024-12-31 23:30:00+00'::timestamptz] d
    `);
    assertInstanceOf(r.a, Date);
    assert.deepStrictEqual(r.a.toISOString(), "2024-12-31T23:30:00.000Z");
    assert.deepStrictEqual(r.b.toISOString(), "2025-01-01T00:30:00.000Z");
    assert.deepStrictEqual(r.c.toISOString(), "2024-12-31T23:30:00.000Z");
    assert.deepStrictEqual(r.d.map((d) => d.toISOString()), ["2024-12-31T23:30:00.000Z"]);
  });

  // The former driver (@db/postgres) decoded this wrongly (year 2025): regression guard.
  it("timestamptz is correct whatever the session time zone", async () => {
    await query(connection, sql`SET TIME ZONE 'Pacific/Kiritimati'`);
    try {
      const r = await one<{ a: Date; tz: string }>(
        sql`SELECT '2024-12-31 23:30:00+00'::timestamptz a, current_setting('TimeZone') tz`,
      );
      assert.deepStrictEqual(r.tz, "Pacific/Kiritimati");
      assert.deepStrictEqual(r.a.toISOString(), "2024-12-31T23:30:00.000Z");
    } finally {
      await query(connection, sql`RESET TIME ZONE`);
    }
  });

  it("json and jsonb are parsed", async () => {
    const r = await one(sql`
      SELECT '{"a":1}'::json a, '{"a":[1,2]}'::jsonb b, ARRAY['{"a":1}'::jsonb] c, 'null'::jsonb d, '"x"'::jsonb e
    `);
    assert.deepStrictEqual(r, { a: { a: 1 }, b: { a: [1, 2] }, c: [{ a: 1 }], d: null, e: "x" });
  });

  it("booleans, null, text and uuid", async () => {
    const r = await one(sql`
      SELECT true a, false b, null::text c, ARRAY[true,false] d, ARRAY['a','b'] e, 'x'::text f,
             '6f1b3b3e-9a4e-4c8e-9e43-2f0d1a2b3c4d'::uuid g
    `);
    assert.deepStrictEqual(r, {
      a: true,
      b: false,
      c: null,
      d: [true, false],
      e: ["a", "b"],
      f: "x",
      g: "6f1b3b3e-9a4e-4c8e-9e43-2f0d1a2b3c4d",
    });
  });

  it("interval and money stay strings, bytea is a Uint8Array", async () => {
    const r = await one<{ i: unknown; m: unknown; b: Uint8Array }>(
      sql`SELECT interval '1 day' i, '3'::money m, 'abc'::bytea b`,
    );
    assert.deepStrictEqual(r.i, "1 day");
    assert.deepStrictEqual(typeof r.m, "string");
    assert(r.b instanceof Uint8Array);
    assert.deepStrictEqual([...r.b], [97, 98, 99]);
  });

  it("empty result is an empty array", async () => {
    assert.deepStrictEqual(await query(connection, sql`SELECT 1 WHERE false`), []);
  });

  it("queryArray returns rows as arrays", async () => {
    assert.deepStrictEqual(await queryArray(connection, sql`SELECT 1::int a, 'x'::text b, 2::int8 c`), [[1, "x", 2]]);
  });

  it("multi-statement text without parameters returns the rows of every statement", async () => {
    const rows = await query<{ n: number }>(connection, sql`SELECT 1 AS n; SELECT 2 AS n`);
    assert.deepStrictEqual(rows.map((r) => r.n), [1, 2]);
  });
});

describe("PostgresConnection - characterization: parameters", () => {
  const connection = connect(1);
  before(() => connection.up());
  after(() => connection.down());

  it("binds text, number, boolean", async () => {
    const [r] = await query(connection, sql`SELECT ${"a"}::text a, ${5}::int b, ${true}::bool c, ${1.5}::float8 d`);
    assert.deepStrictEqual(r, { a: "a", b: 5, c: true, d: 1.5 });
  });

  it("binds a Date as the same instant", async () => {
    const [r] = await query<{ a: Date }>(connection, sql`SELECT ${new Date("2024-12-31T23:30:00Z")}::timestamptz a`);
    assert.deepStrictEqual(r.a.toISOString(), "2024-12-31T23:30:00.000Z");
  });

  it("binds arrays for = ANY(...)", async () => {
    const ints = await query<{ x: number }>(
      connection,
      sql`SELECT x FROM generate_series(1,5) x WHERE x = ANY(${[1, 3]})`,
    );
    assert.deepStrictEqual(ints.map((r) => r.x), [1, 3]);
    const texts = await query<{ x: string }>(
      connection,
      sql`SELECT x FROM unnest(ARRAY['a','b','c']) x WHERE x = ANY(${["a", "c"]})`,
    );
    assert.deepStrictEqual(texts.map((r) => r.x), ["a", "c"]);
    const [empty] = await query(connection, sql`SELECT ${[]}::int[] a`);
    assert.deepStrictEqual(empty, { a: [] });
  });

  it("binds JSON as text and as object", async () => {
    const [a] = await query(connection, sql`SELECT ${JSON.stringify([{ a: 1 }])}::jsonb a`);
    assert.deepStrictEqual(a, { a: [{ a: 1 }] });
    const [b] = await query(connection, sql`SELECT ${{ a: 1 }}::jsonb a`);
    assert.deepStrictEqual(b, { a: { a: 1 } });
  });

  it("binds null and undefined as NULL", async () => {
    const [r] = await query(connection, sql`SELECT ${null}::text a, ${undefined}::text b`);
    assert.deepStrictEqual(r, { a: null, b: null });
  });

  it("binds bigint", async () => {
    const [r] = await query(connection, sql`SELECT ${5n}::int8 a`);
    assert.deepStrictEqual(r, { a: 5 });
  });

  it("binds nested sql fragments and raw identifiers", async () => {
    const [r] = await query(connection, sql`SELECT ${sql`1 + ${2}::int`} a, ${3}::int AS ${raw("b")}`);
    assert.deepStrictEqual(r, { a: 3, b: 3 });
  });

  it("binds bytea", async () => {
    const [r] = await query<{ b: Uint8Array }>(connection, sql`SELECT ${new Uint8Array([1, 2])}::bytea b`);
    assert.deepStrictEqual([...r.b], [1, 2]);
  });

  it("does not interpolate values (injection stays data)", async () => {
    const [r] = await query<{ a: string }>(connection, sql`SELECT ${"'; DROP TABLE x; --"}::text a`);
    assert.deepStrictEqual(r.a, "'; DROP TABLE x; --");
  });
});

describe("PostgresConnection - characterization: errors and transactions", () => {
  const connection = connect(1);
  const table = `test_charac_${Date.now()}`;

  before(async () => {
    await connection.up();
    await query(connection, sql`CREATE TABLE ${raw(table)} (id int PRIMARY KEY, v text)`);
  });
  after(async () => {
    await query(connection, sql`DROP TABLE IF EXISTS ${raw(table)}`);
    await connection.down();
  });

  it("raises the SQLSTATE and the message", async () => {
    const e = await assertRejects(() => query(connection, sql`SELECT blop`));
    assert.deepStrictEqual(sqlState(e), "42703");
    assert((e as Error).message.includes('"blop" does not exist'));
  });

  it("exposes the SQLSTATE and constraint name of a unique violation", async () => {
    await query(connection, sql`INSERT INTO ${raw(table)} (id) VALUES (1)`);
    const e = await assertRejects(() => query(connection, sql`INSERT INTO ${raw(table)} (id) VALUES (1)`));
    assert.deepStrictEqual(sqlState(e), "23505");
    assert.deepStrictEqual(constraint(e), `${table}_pkey`);
  });

  it("rolls back a failed query and the single pooled connection stays usable", async () => {
    await assertRejects(() => query(connection, sql`INSERT INTO ${raw(table)} (id) VALUES (2); SELECT 1/0`));
    const rows = await within(query<{ id: number }>(connection, sql`SELECT id FROM ${raw(table)} WHERE id = 2`));
    assert.deepStrictEqual(rows, []);
  });

  it("a single statement failing on its last row persists nothing and the pooled connection stays usable", async () => {
    const e = await assertRejects(() => query(connection, sql`INSERT INTO ${raw(table)} (id) VALUES (20), (21), (20)`));
    assert.deepStrictEqual(sqlState(e), "23505");
    assert.deepStrictEqual(await within(query(connection, sql`SELECT id FROM ${raw(table)} WHERE id IN (20, 21)`)), []);
  });

  it("a parameterized statement failing leaves nothing behind and the pooled connection stays usable", async () => {
    await assertRejects(() => query(connection, sql`INSERT INTO ${raw(table)} (id) SELECT ${30} / ${0}`));
    assert.deepStrictEqual(await within(query(connection, sql`SELECT id FROM ${raw(table)} WHERE id = ${30}`)), []);
  });

  it("a successful multi-statement text persists every statement, with or without a trailing semicolon", async () => {
    await query(
      connection,
      sql`INSERT INTO ${raw(table)} (id) VALUES (40); INSERT INTO ${raw(table)} (id) VALUES (41);`,
    );
    await query(
      connection,
      sql`INSERT INTO ${raw(table)} (id) VALUES (42); UPDATE ${raw(table)} SET v = 'm' WHERE id = 40`,
    );
    const rows = await query<{ id: number; v: string | null }>(
      connection,
      sql`SELECT id, v FROM ${raw(table)} WHERE id BETWEEN 40 AND 42 ORDER BY id`,
    );
    assert.deepStrictEqual(rows, [{ id: 40, v: "m" }, { id: 41, v: null }, { id: 42, v: null }]);
  });

  it("a multi-statement text failing on the second statement persists nothing (atomic)", async () => {
    await assertRejects(() =>
      query(connection, sql`INSERT INTO ${raw(table)} (id) VALUES (50); INSERT INTO ${raw(table)} (id) VALUES (50)`)
    );
    assert.deepStrictEqual(await within(query(connection, sql`SELECT id FROM ${raw(table)} WHERE id = 50`)), []);
  });

  const statementTimeout = () => query(connection, sql`SELECT current_setting('statement_timeout') AS t`);

  it("SET LOCAL in a multi-statement text applies to the following statement only, then does not leak", async () => {
    const session = await statementTimeout();
    const rows = await query<{ t: string }>(
      connection,
      sql`SET LOCAL statement_timeout = 4321; SELECT current_setting('statement_timeout') AS t`,
    );
    assert.deepStrictEqual(rows, [{ t: "4321ms" }]);
    assert.deepStrictEqual(await statementTimeout(), session);
  });

  it("a lone SET LOCAL has no lasting effect", async () => {
    const session = await statementTimeout();
    await query(connection, sql`SET LOCAL statement_timeout = 4321`);
    assert.deepStrictEqual(await statementTimeout(), session);
  });

  it("queryArray and queryObject return the same rows, parameterized or not", async () => {
    assert.deepStrictEqual(await queryArray(connection, sql`SELECT ${7}::int AS a, 'x'::text AS b`), [[7, "x"]]);
    assert.deepStrictEqual(await query(connection, sql`SELECT ${7}::int AS a, 'x'::text AS b`), [{
      a: 7,
      b: "x",
    }]);
    assert.deepStrictEqual(await queryArray(connection, sql`SELECT 1::int, 2::int`), [[1, 2]]);
    assert.deepStrictEqual(await query(connection, sql`SELECT 1::int AS a`), [{ a: 1 }]);
  });

  it("query commits: the write is visible from another connection", async () => {
    await query(connection, sql`INSERT INTO ${raw(table)} (id, v) VALUES (10, 'x')`);
    const other = connect(1);
    await other.up();
    try {
      assert.deepStrictEqual(await query(other, sql`SELECT v FROM ${raw(table)} WHERE id = 10`), [{ v: "x" }]);
    } finally {
      await other.down();
    }
  });

  it("a single statement autocommits", async () => {
    const probe = sql`SELECT now() = statement_timestamp() AS autocommit`;
    assert.deepStrictEqual(await query(connection, probe), [{ autocommit: true }]);
  });

  it("raw can run statements forbidden in a transaction block (CREATE DATABASE)", async () => {
    const db = `test_charac_db_${Date.now()}`;
    await query(connection, sql`CREATE DATABASE ${raw(db)}`);
    try {
      const e = await assertRejects(() => query(connection, sql`CREATE DATABASE ${raw(`${db}_b`)}; SELECT 1`));
      assert.deepStrictEqual(sqlState(e), "25001");
    } finally {
      await query(connection, sql`DROP DATABASE ${raw(db)}`);
    }
  });

  it("raw does not roll back a failed statement into a poisoned connection", async () => {
    await assertRejects(() => query(connection, sql`SELECT blop`));
    assert.deepStrictEqual(await within(query(connection, sql`SELECT 1::int AS n`)), [{ n: 1 }]);
  });

  it("queryWithTimeout: SET LOCAL does not leak to the next query", async () => {
    const session = await statementTimeout();
    await timed(connection, sql`SELECT 1`, 1500);
    assert.deepStrictEqual(await statementTimeout(), session);
  });

  it("queryWithTimeout: timeout raises 57014 and the single pooled connection stays usable", async () => {
    const e = await assertRejects(() => timed(connection, sql`SELECT pg_sleep(2)`, 100));
    assert.deepStrictEqual(sqlState(e), "57014");
    assert.deepStrictEqual(await within(timed(connection, sql`SELECT 1::int AS n`, 1000)), [{ n: 1 }]);
  });

  it("queryWithTimeout: other errors keep their SQLSTATE", async () => {
    const e = await assertRejects(() => timed(connection, sql`SELECT blop`, 1000));
    assert.deepStrictEqual(sqlState(e), "42703");
    assert.deepStrictEqual(await within(query(connection, sql`SELECT 1::int AS n`)), [{ n: 1 }]);
  });
});

describe("PostgresConnection - characterization: lifecycle and pool", () => {
  it("is not ready before up(), ready after, not ready after down()", async () => {
    const connection = connect(1);
    assert.deepStrictEqual(await connection.isReady(), false);
    await connection.up();
    assert.deepStrictEqual(await connection.isReady(), true);
    await connection.down();
    assert.deepStrictEqual(await connection.isReady(), false);
  });

  it("up() is idempotent", async () => {
    const connection = connect(1);
    await connection.up();
    await connection.up();
    assert.deepStrictEqual(await query(connection, sql`SELECT 1::int AS n`), [{ n: 1 }]);
    await connection.down();
  });

  it("can be brought up again after down()", async () => {
    const connection = connect(1);
    await connection.up();
    await connection.down();
    await connection.up();
    assert.deepStrictEqual(await query(connection, sql`SELECT 1::int AS n`), [{ n: 1 }]);
    await connection.down();
  });

  it("down() is safe when never up", async () => {
    await connect(1).down();
  });

  it("queries fail once down", async () => {
    const connection = connect(1);
    await connection.up();
    await connection.down();
    await assertRejects(() => query(connection, sql`SELECT 1`));
  });

  it("async dispose closes the pool", async () => {
    const connection = connect(1);
    await connection.up();
    await connection[Symbol.asyncDispose]();
    assert.deepStrictEqual(await connection.isReady(), false);
  });

  it("exposes the configured pool size (default 13)", () => {
    assert.deepStrictEqual(connect(5).poolSize, 5);
    setEnv("APP_POSTGRES_POOL_SIZE");
    assert.deepStrictEqual(new PostgresConnection().poolSize, 13);
  });

  it("serialises concurrent queries on a one-connection pool", async () => {
    const connection = connect(1);
    await connection.up();
    try {
      const results = await within(
        Promise.all(
          [1, 2, 3, 4, 5].map((n) =>
            query<{ n: number; pid: number }>(connection, sql`SELECT ${n}::int n, pg_backend_pid() pid`)
          ),
        ),
      );
      assert.deepStrictEqual(results.map((r) => r[0].n), [1, 2, 3, 4, 5]);
      assert.deepStrictEqual(new Set(results.map((r) => r[0].pid)).size, 1);
    } finally {
      await connection.down();
    }
  });

  it("uses at most poolSize backends", async () => {
    const connection = connect(2);
    await connection.up();
    try {
      const results = await within(
        Promise.all(
          Array.from(
            { length: 6 },
            () => query<{ pid: number }>(connection, sql`SELECT pg_backend_pid() pid, pg_sleep(0.05)`),
          ),
        ),
      );
      assert(new Set(results.map((r) => r[0].pid)).size <= 2);
    } finally {
      await connection.down();
    }
  });
});

describe("PostgresConnection - characterization: cursor", () => {
  const connection = connect(1);
  const table = `test_charac_cursor_${Date.now()}`;

  before(async () => {
    await connection.up();
    await query(connection, sql`CREATE TABLE ${raw(table)} (id int PRIMARY KEY)`);
    await query(connection, sql`INSERT INTO ${raw(table)} SELECT generate_series(1, 25)`);
  });
  after(async () => {
    await query(connection, sql`DROP TABLE IF EXISTS ${raw(table)}`);
    await connection.down();
  });

  const all = sql`SELECT id FROM ${raw(table)} ORDER BY id`;
  const stillUsable = async () =>
    assert.deepStrictEqual(await within(query(connection, sql`SELECT 1::int AS n`)), [{ n: 1 }]);

  it("yields batches of the requested size, last one partial", async () => {
    await using cursor = await openCursor<{ id: number }>(connection.getClient(), all);
    const sizes: number[] = [];
    const ids: number[] = [];
    for await (const rows of cursor.read(10)) {
      sizes.push(rows.length);
      ids.push(...rows.map((r) => r.id));
    }
    assert.deepStrictEqual(sizes, [10, 10, 5]);
    assert.deepStrictEqual(ids, Array.from({ length: 25 }, (_, i) => i + 1));
    await stillUsable();
  });

  it("defaults to batches of 100", async () => {
    await using cursor = await openCursor<{ n: number }>(
      connection.getClient(),
      sql`SELECT n::int FROM generate_series(1, 250) n`,
    );
    const sizes: number[] = [];
    for await (const rows of cursor.read()) sizes.push(rows.length);
    assert.deepStrictEqual(sizes, [100, 100, 50]);
  });

  it("decodes values like query()", async () => {
    await using cursor = await openCursor<{ c: number; n: number; d: Date }>(
      connection.getClient(),
      sql`SELECT 5::int8 c, 1.5::numeric n, '2024-12-31 23:30:00+00'::timestamptz d`,
    );
    for await (const rows of cursor.read(10)) {
      assert.deepStrictEqual(rows[0].c, 5);
      assert.deepStrictEqual(rows[0].n, 1.5);
      assert.deepStrictEqual(rows[0].d.toISOString(), "2024-12-31T23:30:00.000Z");
    }
  });

  it("binds parameters", async () => {
    await using cursor = await openCursor<{ id: number }>(
      connection.getClient(),
      sql`SELECT id FROM ${raw(table)} WHERE id > ${20} ORDER BY id`,
    );
    const ids: number[] = [];
    for await (const rows of cursor.read(2)) ids.push(...rows.map((r) => r.id));
    assert.deepStrictEqual(ids, [21, 22, 23, 24, 25]);
  });

  it("yields nothing for an empty result", async () => {
    await using cursor = await openCursor(connection.getClient(), sql`SELECT id FROM ${raw(table)} WHERE false`);
    let batches = 0;
    for await (const _ of cursor.read(10)) batches++;
    assert.deepStrictEqual(batches, 0);
    await stillUsable();
  });

  it("raises the SQL error when opening and releases the client", async () => {
    const e = await assertRejects(() => openCursor(connection.getClient(), sql`SELECT blop`));
    assert.deepStrictEqual(sqlState(e), "42703");
    await stillUsable();
  });

  it("a consumer throwing mid-iteration releases the client", async () => {
    const boom = new Error("boom");
    const err = await assertRejects(async () => {
      await using cursor = await openCursor<{ id: number }>(connection.getClient(), all);
      for await (const _ of cursor.read(5)) throw boom;
    });
    assert.deepStrictEqual(err, boom);
    await stillUsable();
  });

  it("an early break releases the client", async () => {
    {
      await using cursor = await openCursor<{ id: number }>(connection.getClient(), all);
      for await (const _ of cursor.read(5)) break;
    }
    await stillUsable();
  });

  it("disposing without reading releases the client, and twice is harmless", async () => {
    const cursor = await openCursor(connection.getClient(), all);
    await cursor[Symbol.asyncDispose]();
    await cursor[Symbol.asyncDispose]();
    await stillUsable();
  });

  it("an error inside the transaction while fetching releases the client", async () => {
    const e = await assertRejects(async () => {
      await using cursor = await openCursor(
        connection.getClient(),
        sql`SELECT 1 / (n - 3) FROM generate_series(1, 5) n`,
      );
      for await (const _ of cursor.read(10)) { /* consumed */ }
    });
    assert.deepStrictEqual(sqlState(e), "22012");
    await stillUsable();
  });

  it("holds its client: on a one-connection pool another query waits for the cursor", async () => {
    const cursor = await openCursor<{ id: number }>(connection.getClient(), all);
    let done = false;
    const pending = query(connection, sql`SELECT 1::int AS n`).then((r) => {
      done = true;
      return r;
    });
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert.deepStrictEqual(done, false);
    await cursor[Symbol.asyncDispose]();
    assert.deepStrictEqual(await within(pending), [{ n: 1 }]);
  });

  it("two cursors run side by side on a bigger pool", async () => {
    const wide = connect(3);
    await wide.up();
    try {
      await using a = await openCursor<{ id: number }>(wide.getClient(), all);
      await using b = await openCursor<{ id: number }>(wide.getClient(), all);
      const ia = a.read(10)[Symbol.asyncIterator]();
      const ib = b.read(5)[Symbol.asyncIterator]();
      assert.deepStrictEqual((await ia.next()).value?.length, 10);
      assert.deepStrictEqual((await ib.next()).value?.length, 5);
      assert.deepStrictEqual((await within(query(wide, sql`SELECT 1::int AS n`)))[0], { n: 1 });
      await ia.return?.(undefined);
      await ib.return?.(undefined);
    } finally {
      await wide.down();
    }
  });
});

describe("PostgresConnection - robustness", () => {
  it("survives a backend killed during a cursor and stays usable", async () => {
    const connection = connect(2);
    const killer = connect(1);
    await connection.up();
    await killer.up();
    try {
      const cursor = await openCursor<{ n: number }>(
        connection.getClient(),
        sql`SELECT n FROM generate_series(1, 100) n`,
      );
      const it = cursor.read(10)[Symbol.asyncIterator]();
      assert.deepStrictEqual((await it.next()).value?.length, 10);
      await query(
        killer,
        sql`
        SELECT pg_terminate_backend(pid) FROM pg_stat_activity
        WHERE state = 'idle in transaction' AND datname = current_database() AND pid <> pg_backend_pid()
      `,
      );
      await assertRejects(() => it.next());
      assert.deepStrictEqual(await within(query(connection, sql`SELECT 1::int AS n`)), [{ n: 1 }]);
    } finally {
      await killer.down();
      await connection.down();
    }
  });

  it("read() after the cursor is released raises", async () => {
    const connection = connect(1);
    await connection.up();
    try {
      const cursor = await openCursor(connection.getClient(), sql`SELECT 1`);
      await cursor[Symbol.asyncDispose]();
      await assertRejects(() => cursor.read().next(), Error, "cursor disposed");
      assert.deepStrictEqual(await within(query(connection, sql`SELECT 1::int AS n`)), [{ n: 1 }]);
    } finally {
      await connection.down();
    }
  });

  it("up() failure leaves no pool, and concurrent up() share one attempt", async () => {
    setEnv("APP_POSTGRES_INSECURE", "true");
    const bad = new PostgresConnection("postgres://postgres:postgres@127.0.0.1:1/test");
    await assertRejects(() => bad.up());
    assert.deepStrictEqual(await bad.isReady(), false);

    const ok = connect(3);
    try {
      await Promise.all([ok.up(), ok.up(), ok.up()]);
      assert.deepStrictEqual(await ok.isReady(), true);
    } finally {
      await ok.down();
    }
  });

  it("refuses a config object carrying a connectionString", () => {
    setEnv("APP_POSTGRES_INSECURE", "true");
    assertThrows(() => new PostgresConnection({ connectionString: "postgres://x/y" }), Error, "connectionString");
  });
});
