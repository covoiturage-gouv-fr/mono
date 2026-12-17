import { provider } from "#/ilos/common/index.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { raw } from "#/lib/pg/sql.ts";

export interface HonorRepositoryInterface {
  save(type: string, employer: string): Promise<void>;
}

export abstract class HonorRepositoryInterfaceResolver implements HonorRepositoryInterface {
  async save(_type: string, _employer: string): Promise<void> {
    throw new Error("Method not implemented.");
  }
}

export class HonorRepositoryProvider implements HonorRepositoryInterface {
  static readonly ilos = provider({
    identifier: HonorRepositoryInterfaceResolver,
  });
  static readonly inject = [PostgresConnection] as const;

  protected pgConnection: PostgresConnection;
  private readonly table = "honor.tracking";

  constructor(pgConnection: PostgresConnection) {
    this.pgConnection = pgConnection;
  }

  async save(type: string, employer: string): Promise<void> {
    await this.pgConnection.getClient().query(sql`
      INSERT INTO ${raw(this.table)} (type, employer) VALUES (${type}, ${employer})
    `);
  }
}
