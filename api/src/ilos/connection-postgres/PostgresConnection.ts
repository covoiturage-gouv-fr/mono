import type { PoolConfig, QueryConfig, QueryResult } from "pg";
import pg from "pg";
import { assert, number, pattern, refine, string, type } from "superstruct";
import { env_or_default, env_or_int } from "../../lib/env/index.ts";
import { errorCode, taggedLogger } from "../../lib/logger/tagged.ts";
import type { ConnectionInterface, DestroyHookInterface, InitHookInterface } from "../common/index.ts";
import { isPostgresInsecure, pgConnectionConfig } from "./pgConnectionConfig.ts";
import { pgTypeOverrides } from "./pgTypes.ts";

const log = taggedLogger("[pg]");

// Read-only (failover) or connection-level SQLSTATE: the connection is no good, let pg-pool replace it.
const DISCARD_SQLSTATE = /^(08|57P|25006$)/;

/**
 * pg.Pool whose query() keeps the pooled connection after an ordinary SQL error
 * (pg-pool releases it with the error, which destroys it).
 */
class Pool extends pg.Pool {
  constructor(config: PoolConfig) {
    super(config);
    this.query = this.#query as pg.Pool["query"];
  }

  async #query(textOrConfig: string | QueryConfig, values?: unknown[]): Promise<QueryResult> {
    const client = await this.connect();
    let failure: Error | undefined;
    try {
      return await client.query(textOrConfig, values);
    } catch (e) {
      const sqlError = e instanceof pg.DatabaseError && !DISCARD_SQLSTATE.test(e.code ?? "");
      failure = sqlError ? undefined : e as Error;
      log.error("query error", { error: errorCode(e) });
      throw e;
    } finally {
      client.release(failure);
    }
  }
}

export class PostgresConnection
  implements ConnectionInterface<pg.Pool>, InitHookInterface, DestroyHookInterface, AsyncDisposable {
  #pool: pg.Pool | null = null;
  #poolSize = 13;
  #poolConfig: PoolConfig = {};
  #connectionAttempts = 0;
  #upPromise: Promise<void> | null = null;

  constructor(params?: string | PoolConfig | undefined) {
    const { connectionString, config } = this.#configure(params);
    if (isPostgresInsecure()) {
      log.warn("insecure connection", { env: "APP_POSTGRES_INSECURE" });
    }
    if (Intl.DateTimeFormat().resolvedOptions().timeZone !== "UTC" && env_or_default("TZ", "") !== "UTC") {
      log.warn("process time zone is not UTC", { tz: Intl.DateTimeFormat().resolvedOptions().timeZone });
    }

    // 13 = sum of the former pools: 3 (APP_POSTGRES_POOL_SIZE default) + 10 (pg default).
    this.#poolSize = Number(env_or_default("APP_POSTGRES_POOL_SIZE", "13"));

    // Same default as the former pool: 60 s; 0 disables (server defaults apply).
    const timeout = env_or_int("APP_POSTGRES_TIMEOUT", 60_000);
    // `min` connections are kept when idle (kept alive by TCP keepAlive), the others are closed after 10 s.
    this.#poolConfig = this.#validateConfig({
      application_name: "rpc-api",
      ...pgConnectionConfig(connectionString),
      max: this.#poolSize,
      min: Math.min(3, this.#poolSize),
      keepAlive: true,
      idleTimeoutMillis: 10_000,
      types: pgTypeOverrides(),
      ...(timeout > 0
        ? { statement_timeout: timeout, query_timeout: timeout, idle_in_transaction_session_timeout: timeout }
        : {}),
      ...config,
    });
  }

  get poolSize(): number {
    return this.#poolSize;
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

    const pool = new Pool(this.#poolConfig);
    pool.on("error", (e) => log.error("pool error", { error: errorCode(e) }));
    // pg-pool removes its own listener while a client is checked out: a dropped connection would be fatal.
    pool.on("connect", (client) => client.on("error", (e) => log.warn("client error", { error: errorCode(e) })));
    this.#pool = pool;
    try {
      await pool.query("SELECT 1");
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

  #configure(config: string | PoolConfig | undefined): { connectionString: string; config: PoolConfig } {
    switch (typeof config) {
      case "string":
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
        return { connectionString, config: config || {} };
      }
      default:
        throw new Error("Invalid configuration");
    }
  }

  #validateConfig(config: PoolConfig): PoolConfig {
    // Define custom structs for string formats and numerical limits
    const AppName = refine(string(), "AppName", (value: string) => value.length <= 50);
    const Hostname = pattern(string(), /^[a-zA-Z0-9.:-]+$/);
    const Database = pattern(string(), /^[a-zA-Z0-9.:-]+$/);
    const Username = pattern(string(), /^[a-zA-Z0-9.:-]+$/);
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
