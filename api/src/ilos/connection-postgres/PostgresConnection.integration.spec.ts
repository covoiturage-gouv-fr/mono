import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import pg from "pg";
import { env, setEnv } from "../../lib/env/index.ts";
import sql from "../../lib/pg/sql.ts";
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

describe("PostgresConnection - connection", () => {
  // Restore the original CA when done
  // as manipulating the env variables impacts the whole process.
  const originalCA = env("APP_POSTGRES_CA");
  after(() => {
    if (originalCA) setEnv("APP_POSTGRES_CA", originalCA);
    else setEnv("APP_POSTGRES_CA");
  });

  async function testConnection(params?: string | pg.PoolConfig | undefined) {
    let connection: PostgresConnection | null = null;
    try {
      connection = new PostgresConnection(params);
      await connection.up();
      assert(await connection.isReady());
      await connection.down();
      assert(await connection.isReady() === false);
    } catch (e) {
      e instanceof Error && console.error(e.message);
      throw e;
    } finally {
      connection && await connection.isReady() && await connection.down();
    }
  }

  it("should connect without parameters", async () => {
    // Force insecure connection to bypass the missing certificate
    setEnv("APP_POSTGRES_INSECURE", "true");
    await testConnection();
  });

  it("should connect with a connection string", async () => {
    // Force insecure connection to bypass the missing certificate
    setEnv("APP_POSTGRES_INSECURE", "true");
    await testConnection(env("APP_POSTGRES_URL"));
  });

  it("should crash on missing certificate without forcing insecure", async () => {
    // Remove the insecure connection
    setEnv("APP_POSTGRES_CA");
    setEnv("APP_POSTGRES_INSECURE");

    let connection: PostgresConnection | null = null;
    try {
      connection = new PostgresConnection();
      await connection.up();
      assert(false, "Should have thrown an error");
    } catch (e) {
      assert(e instanceof Error);
      assert(e.message.includes("APP_POSTGRES_CA or APP_POSTGRES_INSECURE must be set"));
    } finally {
      connection && await connection.down();
    }
  });

  it("should crash on rogue certificate", async () => {
    try {
      // Remove the insecure connection
      setEnv("APP_POSTGRES_CA", "rogue-certificate");
      setEnv("APP_POSTGRES_INSECURE");

      let connection: PostgresConnection | null = null;
      try {
        connection = new PostgresConnection();
        await connection.up();
        assert(false, "Should have thrown an error");
      } catch (_e) {
        assert(_e instanceof Error);
      } finally {
        connection && await connection.down();
      }
    } catch (e) {
      assert(e instanceof Error);
      assert(e.message.includes("The server isn't accepting TLS connections"));
    }
  });

  it("should dispose the connection when leaving scope", async () => {
    // Force insecure connection to bypass the missing certificate
    setEnv("APP_POSTGRES_INSECURE", "true");

    await (async () => {
      await using connection = new PostgresConnection();
      await connection.up();
      assert(await connection.isReady());
    })();

    // @ts-expect-error connection is out of scope
    assert(typeof connection === "undefined");
    // test should not leak as the connection is disposed
  });
});

describe("PostgresConnection - poolSize", () => {
  it("should set the pool size", async () => {
    // Force insecure connection to bypass the missing certificate
    setEnv("APP_POSTGRES_INSECURE", "true");

    // Set the pool size to 5
    setEnv("APP_POSTGRES_POOL_SIZE", "5");
    assert(new PostgresConnection().poolSize === 5);

    // Use the default pool size
    setEnv("APP_POSTGRES_POOL_SIZE");
    assert(new PostgresConnection().poolSize === 13);
  });

  it("13 connexions par défaut (3 ex-Deno + 10 ex-Legacy), 3 gardées au repos, les autres fermées après 10 s", async () => {
    setEnv("APP_POSTGRES_INSECURE", "true");
    setEnv("APP_POSTGRES_POOL_SIZE");
    const connection = new PostgresConnection();
    await connection.up();
    try {
      const { max, min, idleTimeoutMillis } = connection.getClient().options;
      assert.deepStrictEqual({ max, min, idleTimeoutMillis }, { max: 13, min: 3, idleTimeoutMillis: 10_000 });
    } finally {
      await connection.down();
    }
  });
});

describe("PostgresConnection - query helpers", () => {
  // Force insecure connection to bypass the missing certificate
  setEnv("APP_POSTGRES_INSECURE", "true");
  setEnv("APP_POSTGRES_DEBUG");

  const connection = new PostgresConnection();
  const series = sql`SELECT * FROM generate_series(1, 10)`;

  before(async () => {
    await connection.up();
  });

  after(async () => {
    await connection.down();
  });

  it("should use query as queryObject", async () => {
    const results = await query<{ generate_series: number }>(connection, series);
    assert(results.length === 10);
    assert(results[0].generate_series === 1);
    assert(results[9].generate_series === 10);
  });

  it("should use queryArray", async () => {
    const results = await queryArray<[number]>(connection, series);
    assert(results.length === 10);
    assert(results[0][0] === 1);
    assert(results[9][0] === 10);
  });

  it("should use queryObject", async () => {
    const results = await query<{ generate_series: number }>(connection, series);
    assert(results.length === 10);
    assert(results[0].generate_series === 1);
    assert(results[9].generate_series === 10);
  });
});

describe("PostgresConnection - transaction", () => {
  // Force insecure connection to bypass the missing certificate
  setEnv("APP_POSTGRES_INSECURE", "true");
  setEnv("APP_POSTGRES_DEBUG");

  const connection = new PostgresConnection();

  before(async () => {
    await connection.up();
    await query(connection, sql`CREATE TABLE IF NOT EXISTS test_transaction (id SERIAL PRIMARY KEY)`);
  });

  after(async () => {
    await query(connection, sql`DROP TABLE IF EXISTS test_transaction`);
    await connection.down();
  });

  it("should use transaction and rollback", async () => {
    const client = await connection.getClient().connect();
    try {
      await client.query("BEGIN");
      await client.query(sql`INSERT INTO test_transaction (id) VALUES (1)`);
      await client.query(sql`INSERT INTO test_transaction (id) VALUES (2)`);
      await client.query(sql`INSERT INTO test_transaction (id) VALUES (3)`);

      // Insert entries in a transsaction
      let { rows } = await client.query<{ id: number }>("SELECT * FROM test_transaction ORDER BY id");
      assert(rows.length === 3);
      assert(rows[0].id === 1);
      assert(rows[1].id === 2);
      assert(rows[2].id === 3);

      // Rollback to discard the new entries
      await client.query("ROLLBACK");

      // Check that the entries are not present
      ({ rows } = await client.query<{ id: number }>("SELECT * FROM test_transaction ORDER BY id"));
      assert(rows.length === 0);
    } finally {
      client.release();
    }
  });

  it("should crash on insert if read_only", async () => {
    const client = await connection.getClient().connect();
    try {
      await client.query("BEGIN READ ONLY");
      const e = await assertRejects(() => client.query(sql`INSERT INTO test_transaction (id) VALUES (1)`));
      assert(e instanceof pg.DatabaseError && e.code === "25006");
      await client.query("ROLLBACK");
    } finally {
      client.release();
    }
  });
});

describe("PostgresConnection - cursor", () => {
  // Force insecure connection to bypass the missing certificate
  setEnv("APP_POSTGRES_INSECURE", "true");
  const connection = new PostgresConnection();

  before(async () => {
    await connection.up();
    await query(connection, sql`CREATE TABLE IF NOT EXISTS test_cursor (id SERIAL PRIMARY KEY)`);
    await query(connection, sql`TRUNCATE TABLE test_cursor`);
    await query(
      connection,
      sql`INSERT INTO test_cursor (id) SELECT generate_series AS id FROM generate_series(1, 100)`,
    );
  });

  after(async () => {
    await query(connection, sql`DROP TABLE IF EXISTS test_cursor`);
    await connection.down();
  });

  it("should use cursor AsyncIterator", async () => {
    await using cursor = await openCursor<{ id: number }>(
      connection.getClient(),
      sql`SELECT * FROM test_cursor ORDER BY id`,
    );

    // concat all rows in a big array
    const results = [] as { id: number }[];
    for await (const rows of cursor.read(10)) {
      assert(rows.length === 10);
      results.push(...rows);
    }

    assert(results.length === 100);
    assert(results[0].id === 1);
    assert(results[99].id === 100);
  });

  it("should handle SQL errors in cursor", async () => {
    try {
      await using _cursor = await openCursor<{ id: number }>(connection.getClient(), sql`SELECT blop`);
    } catch (e) {
      assert(e instanceof pg.DatabaseError);
      assert(e.message.includes('"blop" does not exist'));
    }
  });
});

describe("PostgresConnection - int8 decoder", () => {
  // Postgres int8 / bigint (OID 20) values come from COUNT/SUM and must be
  // JSON-serialisable. Without a custom decoder, the driver returns
  // a string or native BigInt and Express res.json() throws
  // "Do not know how to serialize a BigInt" (see issue #3176).
  setEnv("APP_POSTGRES_INSECURE", "true");
  const connection = new PostgresConnection();

  before(async () => {
    await connection.up();
  });

  after(async () => {
    await connection.down();
  });

  it("should decode bigint columns to number", async () => {
    const rows = await query<{ c: unknown; s: unknown; n: unknown }>(
      connection,
      sql`SELECT COUNT(*)::bigint AS c, 5::bigint AS s, 9007199254740991::bigint AS n FROM generate_series(1, 3)`,
    );
    assert(rows.length === 1);
    assert(typeof rows[0].c === "number", `expected number, got ${typeof rows[0].c}`);
    assert(typeof rows[0].s === "number", `expected number, got ${typeof rows[0].s}`);
    assert(typeof rows[0].n === "number", `expected number, got ${typeof rows[0].n}`);
    assert(rows[0].c === 3);
    assert(rows[0].s === 5);
  });

  it("should be JSON-serialisable", async () => {
    const rows = await query<{ journeys: unknown }>(
      connection,
      sql`SELECT COUNT(*)::bigint AS journeys FROM generate_series(1, 10)`,
    );
    const json = JSON.stringify(rows);
    assert(json.includes('"journeys":10'));
  });

  it("queryWithTimeout interrompt une requête trop longue (57014) puis reste utilisable", async () => {
    const err = await assertRejects(() => timed(connection, sql`SELECT pg_sleep(2)`, 100));
    assert(err instanceof pg.DatabaseError && err.code === "57014");
    const rows = await timed<{ n: number }>(connection, sql`SELECT 1::int AS n`, 1000);
    assert(rows[0].n === 1);
  });
});

describe("PostgresConnection - erreur SQL", () => {
  setEnv("APP_POSTGRES_INSECURE", "true");
  const connection = new PostgresConnection({ max: 1 });
  const pid = async () =>
    (await connection.getClient().query<{ pid: number }>("SELECT pg_backend_pid() AS pid")).rows[0].pid;

  before(() => connection.up());
  after(() => connection.down());

  it("garde la connexion poolée après une erreur SQL ordinaire", async () => {
    const backend = await pid();
    const err = await assertRejects(() => connection.getClient().query("SELECT 1 / 0"));
    assert(err instanceof pg.DatabaseError && err.code === "22012");
    assert.deepStrictEqual(await pid(), backend);
    assert.deepStrictEqual(connection.getClient().totalCount, 1);
  });

  it("garde la connexion après une erreur SQL paramétrée", async () => {
    const backend = await pid();
    await assertRejects(() => connection.getClient().query(sql`SELECT ${"x"}::int`));
    assert.deepStrictEqual(await pid(), backend);
  });

  it("jette la connexion sur une erreur de lecture seule (25006, bascule de la base)", async () => {
    const backend = await pid();
    await connection.getClient().query("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY");
    const err = await assertRejects(() => connection.getClient().query("CREATE TEMP TABLE t25006 (id int)"));
    assert(err instanceof pg.DatabaseError && err.code === "25006");
    assert.notDeepStrictEqual(await pid(), backend);
  });

  it("jette la connexion sur une erreur hors SQL (délai client)", async () => {
    const backend = await pid();
    const err = await assertRejects(() =>
      connection.getClient().query({ text: "SELECT pg_sleep(1)", query_timeout: 50 } as pg.QueryConfig)
    );
    assert(!(err instanceof pg.DatabaseError));
    assert.notDeepStrictEqual(await pid(), backend);
  });
});

describe("PostgresConnection - APP_POSTGRES_TIMEOUT", () => {
  it("applies statement_timeout to every query when set", async () => {
    setEnv("APP_POSTGRES_INSECURE", "true");
    const original = env("APP_POSTGRES_TIMEOUT");
    setEnv("APP_POSTGRES_TIMEOUT", "300");
    const connection = new PostgresConnection();
    setEnv("APP_POSTGRES_TIMEOUT", original);
    await connection.up();
    try {
      const err = await assertRejects(() => connection.getClient().query("SELECT pg_sleep(2)"));
      assert(err instanceof Error);
      assert(/timeout/i.test(err.message));
    } finally {
      await connection.down();
    }
  });
});

describe("PostgresConnection - délais par défaut", () => {
  const original = env("APP_POSTGRES_TIMEOUT");
  const settings = async (c: PostgresConnection) =>
    (await c.getClient().query<{ st: string; it: string }>(
      "SELECT current_setting('statement_timeout') AS st, current_setting('idle_in_transaction_session_timeout') AS it",
    )).rows[0];

  it("60 s sans APP_POSTGRES_TIMEOUT (statement, query, idle in transaction), comme l'ancien pool Legacy", async () => {
    setEnv("APP_POSTGRES_INSECURE", "true");
    setEnv("APP_POSTGRES_TIMEOUT");
    const connection = new PostgresConnection({ max: 1 });
    setEnv("APP_POSTGRES_TIMEOUT", original);
    await connection.up();
    try {
      assert.deepStrictEqual(await settings(connection), { st: "1min", it: "1min" });
      assert.deepStrictEqual((connection.getClient().options as pg.PoolConfig).query_timeout, 60_000);
    } finally {
      await connection.down();
    }
  });

  it("APP_POSTGRES_TIMEOUT=0 n'en pose aucun (valeurs du serveur)", async () => {
    setEnv("APP_POSTGRES_INSECURE", "true");
    setEnv("APP_POSTGRES_TIMEOUT", "0");
    const connection = new PostgresConnection({ max: 1 });
    setEnv("APP_POSTGRES_TIMEOUT", original);
    await connection.up();
    try {
      assert.deepStrictEqual(await settings(connection), { st: "0", it: "0" });
      assert(!(connection.getClient().options as pg.PoolConfig).query_timeout);
    } finally {
      await connection.down();
    }
  });
});
