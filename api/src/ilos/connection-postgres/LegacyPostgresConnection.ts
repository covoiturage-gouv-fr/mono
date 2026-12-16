import type { ConnectionInterface, DestroyHookInterface, InitHookInterface } from "@/ilos/common/index.ts";
import { env_or_fail, env_or_int } from "@/lib/env/index.ts";
import { errorCode, taggedLogger } from "@/lib/logger/tagged.ts";
import type { PoolConfig } from "dep:pg";
import pg from "dep:pg";
import { pgConnectionConfig } from "./pgConnectionConfig.ts";

const log = taggedLogger("[pg]");

export const PgPoolStatus = {
  UP: "UP",
  DOWN: "DOWN",
  ERROR: "ERROR",
} as const;
export type PgPoolStatus = (typeof PgPoolStatus)[keyof typeof PgPoolStatus];

export class PgPool extends pg.Pool {
  protected _status: PgPoolStatus = PgPoolStatus.DOWN;

  constructor(config?: PoolConfig) {
    super(config);

    /**
     * @doc https://node-postgres.com/apis/pool#events
     *
     * acquire: Whenever the pool establishes a new client connection to the
     *          PostgreSQL backend it will emit the connect event with the
     *          newly connected client.
     * error:   When a client is sitting idly in the pool it can still emit
     *          errors because it is connected to a live backend.
     * release: Whenever a client is released back into the pool.
     * remove:  Whenever a client is closed & removed from the pool.
     */
    this.on("acquire", () => {
      this._status = PgPoolStatus.UP;
    });

    this.on("error", (err: Error) => {
      log.error("pool error", { error: errorCode(err) });
      this._status = PgPoolStatus.ERROR;
    });

    this.on("remove", () => {
      const { totalCount, idleCount, waitingCount } = this;
      log.debug("client removed", { total: totalCount, idle: idleCount, waiting: waitingCount });
    });
  }

  get status(): PgPoolStatus {
    return this._status;
  }

  get connected(): boolean {
    return this._status === PgPoolStatus.UP;
  }

  override async end(): Promise<void> {
    this._status = PgPoolStatus.DOWN;
    await super.end();
  }
}

/**
 * @deprecated replaced by DenoPostgresConnection
 */
export class LegacyPostgresConnection implements ConnectionInterface<PgPool>, InitHookInterface, DestroyHookInterface {
  protected config: PoolConfig;
  private readonly pgUrl: string;
  private database: string = "";
  protected pool: PgPool;
  protected _status: PgPoolStatus = PgPoolStatus.DOWN;

  constructor(config: PoolConfig) {
    this.config = config;
    const timeout = env_or_int("APP_POSTGRES_TIMEOUT", 60000);
    this.pgUrl = config.connectionString || env_or_fail("APP_POSTGRES_URL");
    this.database = new URL(this.pgUrl)?.pathname || "";

    // Champ par champ : pg ré-analyse connectionString et son sslmode écraserait `ssl`.
    const { connectionString: _dsn, ...rest } = config;
    this.pool = new PgPool({
      ...pgConnectionConfig(this.pgUrl),
      statement_timeout: timeout,
      query_timeout: timeout,
      idle_in_transaction_session_timeout: timeout,
      ...rest,
    });
  }

  /**
   * Helper to the pool status
   */
  get connected(): boolean {
    return this.pool.connected;
  }

  async init(): Promise<void> {
    await this.up();
  }

  async up(): Promise<void> {
    await this.pool.query("SELECT NOW()");
    log.debug("connected", { database: this.database });
  }

  async destroy(): Promise<void> {
    await this.down();
  }

  async down(): Promise<void> {
    log.debug("disconnecting", { database: this.database });
    this.pool.connected && await this.pool.end();
  }

  getClient(): PgPool {
    return this.pool;
  }
}
