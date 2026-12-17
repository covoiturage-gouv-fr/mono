import type { Pool, PoolClient, QueryConfig, QueryResult, QueryResultRow } from "pg";
import { errorCode, taggedLogger } from "../../lib/logger/tagged.ts";

const log = taggedLogger("[pg]");

export type Cursor<TResult> = {
  read: (rowCount?: number) => AsyncGenerator<TResult[]>;
  [Symbol.asyncDispose]: () => Promise<void>;
};

// Returns the rollback failure: the client is then in an unknown state and must not go back to the pool.
export async function rollback(client: PoolClient): Promise<Error | undefined> {
  try {
    await client.query("ROLLBACK");
  } catch (e) {
    return e instanceof Error ? e : new Error(String(e));
  }
}

// One transaction with a local `statement_timeout`: overrun = SQLSTATE 57014.
export async function queryWithTimeout<TRow extends QueryResultRow = QueryResultRow>(
  pool: Pool,
  query: QueryConfig,
  timeoutMs: number,
): Promise<QueryResult<TRow>> {
  const client = await pool.connect();
  let failure: Error | undefined;
  try {
    await client.query("BEGIN");
    await client.query(`SET LOCAL statement_timeout = ${Math.trunc(timeoutMs)}`);
    const result = await client.query<TRow>(query);
    await client.query("COMMIT");
    return result;
  } catch (e) {
    failure = await rollback(client);
    throw e;
  } finally {
    client.release(failure);
  }
}

// Server-side cursor: holds one pooled client (inside a transaction) until the cursor is disposed.
export async function cursor<TRow extends QueryResultRow = QueryResultRow>(
  pool: Pool,
  query: QueryConfig,
): Promise<Cursor<TRow>> {
  let disposed = false;
  const client = await pool.connect();
  const cursorName = `cursor_${Date.now()}_${Math.random().toString(36).slice(2)}`;

  try {
    await client.query("BEGIN");
    log.debug("creating cursor", { cursor: cursorName });
    await client.query({ text: `DECLARE ${cursorName} CURSOR FOR ${query.text}`, values: query.values });

    const dispose = async () => {
      if (disposed) return;
      disposed = true;

      let failure: Error | undefined;
      try {
        await client.query(`CLOSE ${cursorName}`);
        await client.query("COMMIT");
      } catch (_e) {
        failure = await rollback(client);
      } finally {
        client.release(failure);
      }
    };

    return {
      [Symbol.asyncDispose]: dispose,
      read: async function* (rowCount = 100): AsyncGenerator<TRow[]> {
        try {
          let rows: TRow[] = [];
          do {
            if (disposed) throw new Error("cursor disposed");
            ({ rows } = await client.query<TRow>(`FETCH FORWARD ${rowCount} FROM ${cursorName}`));
            if (rows.length) yield rows;
          } while (rows.length);
        } finally {
          await dispose();
        }
      },
    };
  } catch (e) {
    client.release(await rollback(client));
    log.error("cursor error", { error: errorCode(e) });
    throw e;
  }
}
