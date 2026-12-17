import { provider } from "#/ilos/common/meta.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { raw } from "#/lib/pg/sql.ts";

export class OperatorRepository {
  static readonly ilos = provider();
  static readonly inject = [PostgresConnection] as const;

  protected denoConnection: PostgresConnection;
  public readonly table = "operator.operators";

  constructor(denoConnection: PostgresConnection) {
    this.denoConnection = denoConnection;
  }

  // Soft-deleted operators still exist: their leftover keys must stay readable and deletable
  async exists(operator_id: number, { active = false } = {}): Promise<boolean> {
    if (!operator_id) return false;

    const { rows } = await this.denoConnection.getClient().query<{ _id: number }>(sql`
      SELECT _id FROM ${raw(this.table)}
      WHERE _id = ${operator_id} ${active ? sql`AND deleted_at IS NULL` : sql``}
      LIMIT 1
    `);

    return rows.length > 0;
  }
}
