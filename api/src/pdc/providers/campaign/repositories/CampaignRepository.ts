import { provider } from "#/ilos/common/meta.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { raw } from "#/lib/pg/sql.ts";

export class CampaignRepository {
  static readonly ilos = provider();
  static readonly inject = [PostgresConnection] as const;

  protected connection: PostgresConnection;
  readonly table = "policy.policies";

  constructor(connection: PostgresConnection) {
    this.connection = connection;
  }

  public async findByRange(start: Date, end: Date): Promise<number[]> {
    const { rows: campaigns } = await this.connection.getClient().query<{ _id: number }>(sql`
      SELECT _id
      FROM ${raw(this.table)}
      WHERE NOT (end_date < ${start} OR start_date > ${end})
        AND status <> 'draft'
      ORDER BY 1
    `);

    return campaigns.map((c) => c._id);
  }

  /** Campaigns with at least one instant to compute in [start, end), as clamped by ApplyAction.processPolicy */
  public async findApplicableByRange(start: Date, end: Date): Promise<number[]> {
    const { rows: campaigns } = await this.connection.getClient().query<{ _id: number }>(sql`
      SELECT _id
      FROM ${raw(this.table)}
      WHERE GREATEST(start_date, ${start}::timestamptz) < LEAST(end_date, ${end}::timestamptz)
        AND status <> 'draft'
        AND deleted_at IS NULL
      ORDER BY 1
    `);

    return campaigns.map((c) => c._id);
  }
}
