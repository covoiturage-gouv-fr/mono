import type { PoolClient, PoolConfig } from "dep:pg";
import pg from "dep:pg";
import { assert, number, pattern, refine, string, type } from "dep:superstruct";
import { env_or_default } from "../../lib/env/index.ts";
import { errorCode, taggedLogger } from "../../lib/logger/tagged.ts";
import sql, { Sql } from "../../lib/pg/sql.ts";
import type { ConnectionInterface, DestroyHookInterface, InitHookInterface } from "../common/index.ts";
import { isPostgresInsecure, pgConnectionConfig } from "./pgConnectionConfig.ts";
import { pgTypeOverrides } from "./pgTypes.ts";

export type Cursor<TResult> = {
  read: (rowCount?: number) => AsyncGenerator<TResult[]>;
  [Symbol.asyncDispose]: () => Promise<void>;
};

const log = taggedLogger("[pg]");

export class DenoPostgresConnection
  implements ConnectionInterface<pg.Pool>, InitHookInterface, DestroyHookInterface, AsyncDisposable {
  #id = DenoPostgresConnection.id("pool");
  #pool: pg.Pool | null = null;
  #poolSize = 3;
  #poolConfig: PoolConfig = {};
  #connectionAttempts = 0;
  #upPromise: Promise<void> | null = null;
  #connectionString = "";

  /**
   * Generate a unique transaction name
   */
  static id(prefix: "transaction" | "cursor" | "pool" = "transaction"): string {
    return `${prefix}_${new Date().getTime()}_${Math.random().toString(36).slice(2)}`.toLowerCase();
  }

  constructor(params?: string | PoolConfig | undefined) {
    const { connectionString, config } = this.#configure(params);
    if (isPostgresInsecure()) {
      log.warn("insecure connection", { env: "APP_POSTGRES_INSECURE" });
    }
    if (Intl.DateTimeFormat().resolvedOptions().timeZone !== "UTC" && env_or_default("TZ", "") !== "UTC") {
      log.warn("process time zone is not UTC", { tz: Intl.DateTimeFormat().resolvedOptions().timeZone });
    }

    /**
     * Set the pool size
     *
     * @default 3
     */
    this.#poolSize = Number(env_or_default("APP_POSTGRES_POOL_SIZE", "3"));

    // No statement/acquire timeouts: queries and cursors may run for long.
    // idleTimeoutMillis 0: pooled connections are never closed when idle (kept alive by TCP keepAlive).
    this.#poolConfig = this.#validateConfig({
      application_name: "rpc-api",
      ...pgConnectionConfig(connectionString),
      max: this.#poolSize,
      keepAlive: true,
      idleTimeoutMillis: 0,
      types: pgTypeOverrides(),
      ...config,
    });
  }

  get id(): string {
    return this.#id;
  }

  get pool(): pg.Pool {
    return this.getClient();
  }

  get poolSize(): number {
    return this.#poolSize;
  }

  get poolConfig(): PoolConfig {
    return this.#poolConfig;
  }

  get connectionString(): string {
    return this.#connectionString;
  }

  /**
   * Get the pool instance (and not a client)
   *
   * @example
   * ```ts
   * const client = await connection.getClient().connect();
   * try {
   *   const result = await client.query("SELECT * FROM users");
   * } finally {
   *   client.release();
   * }
   * ```
   */
  getClient(): pg.Pool {
    if (!this.#pool) {
      throw new Error("Pool is not initialized");
    }

    return this.#pool;
  }

  // InitHookInterface mapping
  async init(): Promise<void> {
    await this.up();
  }

  // DestroyHookInterface mapping
  async destroy(): Promise<void> {
    await this.down();
  }

  // AsyncDisposable interface mapping
  [Symbol.asyncDispose](): Promise<void> {
    return this.down();
  }

  // One pool at a time: concurrent callers share the same attempt.
  up(): Promise<void> {
    return this.#upPromise ??= this.#up().finally(() => this.#upPromise = null);
  }

  async #up(): Promise<void> {
    if (++this.#connectionAttempts > 5) {
      throw new Error("Connection attempts exceeded");
    }

    log.debug("connecting", { database: this.#poolConfig.database });

    if (await this.isReady()) {
      log.debug("already connected", { database: this.#poolConfig.database });
      return;
    }

    const pool = new pg.Pool(this.#poolConfig);
    pool.on("error", (e) => log.error("pool error", { error: errorCode(e) }));
    // pg-pool removes its own listener while a client is checked out: a dropped connection would be fatal.
    pool.on("connect", (client) => client.on("error", (e) => log.warn("client error", { error: errorCode(e) })));
    this.#pool = pool;
    try {
      await this.query(sql`SELECT 1`);
    } catch (e) {
      this.#pool = null;
      await pool.end().catch(() => {});
      throw e;
    }

    this.#connectionAttempts = 0;
    log.debug("connected", { database: this.#poolConfig.database });
  }

  async down(): Promise<void> {
    const pool = this.#pool;
    this.#pool = null;
    pool && await pool.end();
    log.debug("disconnected", { database: this.#poolConfig.database });
  }

  isReady(): Promise<boolean> {
    return Promise.resolve(this.#pool !== null);
  }

  async query<TResult>(sql: Sql): Promise<TResult[]> {
    return this.#wrap<TResult>(sql, "object");
  }

  // Une transaction avec `statement_timeout` local : dépassement = erreur SQLSTATE 57014.
  async queryWithTimeout<TResult>(sql: Sql, timeoutMs: number): Promise<TResult[]> {
    const client = await this.getClient().connect();
    let failure: Error | undefined;
    try {
      await client.query(`BEGIN`);
      await client.query(`SET LOCAL statement_timeout = ${Math.trunc(timeoutMs)}`);
      const result = await client.query(toQuery(sql, "object"));
      await client.query(`COMMIT`);
      return rowsOf<TResult>(result);
    } catch (e) {
      failure = await rollback(client);
      throw e;
    } finally {
      client.release(failure);
    }
  }

  async queryArray<TResult>(sql: Sql): Promise<TResult[]> {
    return this.#wrap<TResult>(sql, "array");
  }

  async queryObject<TResult>(sql: Sql): Promise<TResult[]> {
    return this.#wrap<TResult>(sql, "object");
  }

  async raw<TResult>(sql: Sql): Promise<TResult[]> {
    return this.#wrap<TResult>(sql, "object", false);
  }

  async cursor<TResult>(sql: Sql): Promise<Cursor<TResult>> {
    // keep client alive for the lifetime of the cursor object
    let disposed = false;
    const client = await this.getClient().connect();
    const cursorName = DenoPostgresConnection.id("cursor");

    try {
      await client.query(`BEGIN`);
      log.debug("creating cursor", { cursor: cursorName });

      await client.query({ text: `DECLARE ${cursorName} CURSOR FOR ${sql.text}`, values: sql.values });

      const dispose = async () => {
        if (disposed) return;
        disposed = true;

        let failure: Error | undefined;
        try {
          await client.query(`CLOSE ${cursorName}`);
          await client.query(`COMMIT`);
        } catch (_e) {
          failure = await rollback(client);
        } finally {
          client.release(failure);
        }
      };

      return {
        [Symbol.asyncDispose]: dispose,
        read: async function* (rowCount: number = 100): AsyncGenerator<TResult[]> {
          try {
            let rows: TResult[] = [];
            do {
              if (disposed) throw new Error("cursor disposed");
              ({ rows } = await client.query<TResult & pg.QueryResultRow>(
                `FETCH FORWARD ${rowCount} FROM ${cursorName}`,
              ));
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

  async #wrap<TResult>(sql: Sql, format: "array" | "object", atomic = isMultiStatement(sql)): Promise<TResult[]> {
    const pool = this.getClient();
    const client = await pool.connect();
    if (!atomic) {
      // pg-pool détruit la connexion si release() reçoit une erreur : on ne le fait que hors erreur SQL.
      let failure: Error | undefined;
      try {
        return rowsOf<TResult>(await client.query(toQuery(sql, format)));
      } catch (e) {
        failure = e instanceof pg.DatabaseError ? undefined : e as Error;
        log.error("query error", { error: errorCode(e) });
        throw e;
      } finally {
        client.release(failure);
      }
    }

    let failure: Error | undefined;
    try {
      await client.query(`BEGIN`);
      const result = await client.query(toQuery(sql, format));
      await client.query(`COMMIT`);
      return rowsOf<TResult>(result);
    } catch (e) {
      failure = await rollback(client);
      log.error("transaction error", { error: errorCode(e) });
      throw e;
    } finally {
      client.release(failure);
    }
  }

  #configure(config: string | PoolConfig | undefined): { connectionString: string; config: PoolConfig } {
    switch (typeof config) {
      case "string":
        this.#connectionString = config;
        return { connectionString: config, config: {} };
      case "object":
      case "undefined": {
        if (config && "connectionString" in config) {
          throw new Error("connectionString is not accepted in the config: its sslmode would override the CA");
        }
        const connectionString = env_or_default("APP_POSTGRES_URL", "");
        if (!connectionString.length) {
          throw new Error("APP_POSTGRES_URL is not set");
        }
        this.#connectionString = connectionString;
        return { connectionString, config: config || {} };
      }
      default:
        throw new Error("Invalid configuration");
    }
  }

  #validateConfig(config: PoolConfig): PoolConfig {
    // Define custom structs for string formats and numerical limits
    const AppName = refine(string(), "AppName", (value: string) => value.length <= 50);
    const Hostname = pattern(string(), /^[a-zA-Z0-9.-]+$/);
    const Database = pattern(string(), /^[a-zA-Z0-9_-]+$/);
    const Username = pattern(string(), /^[a-zA-Z0-9_-]+$/);
    const Port = refine(number(), "Port", (val: number) => val > 0 && val <= 65535);
    const PoolMax = refine(number(), "PoolMax", (val: number) => Number.isInteger(val) && val >= 1);

    assert(
      config,
      type({
        application_name: AppName,
        host: Hostname,
        port: Port,
        database: Database,
        user: Username,
        password: string(),
        max: PoolMax,
      }),
    );

    return config;
  }
}

// Returns the rollback failure: the client is then in an unknown state and must not go back to the pool.
export async function rollback(client: PoolClient): Promise<Error | undefined> {
  try {
    await client.query(`ROLLBACK`);
  } catch (e) {
    return e instanceof Error ? e : new Error(String(e));
  }
}

// Only a parameterless text can hold several statements (simple protocol); a semicolon followed by more text is the marker.
function isMultiStatement(sql: Sql): boolean {
  return sql.values.length === 0 && /;\s*\S/.test(sql.text);
}

// No parameters = simple protocol, which accepts several statements in one text.
function toQuery(sql: Sql, rowMode: "array" | "object") {
  return {
    text: sql.text,
    values: sql.values.length ? sql.values : undefined,
    rowMode: rowMode === "array" ? "array" : undefined,
  };
}

// A multi-statement text returns one result per statement.
function rowsOf<TResult>(result: pg.QueryResult | pg.QueryResult[]): TResult[] {
  return (Array.isArray(result) ? result : [result]).flatMap((r) => r.rows) as TResult[];
}
