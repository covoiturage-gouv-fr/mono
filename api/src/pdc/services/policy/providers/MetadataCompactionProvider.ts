import { provider } from "../../../../ilos/common/meta.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { raw } from "../../../../lib/pg/sql.ts";

interface CompactOptions {
  dryRun?: boolean;
  batchSize?: number;
  maxRows?: number;
}

export class MetadataCompactionProvider {
  static readonly ilos = provider();
  static readonly inject = [PostgresConnection] as const;

  protected connection: PostgresConnection;
  public readonly table = "policy.policy_metas";

  constructor(connection: PostgresConnection) {
    this.connection = connection;
  }

  async listPolicyIds(): Promise<number[]> {
    const { rows } = await this.connection.getClient().query<{ policy_id: number }>(sql`
      SELECT DISTINCT policy_id FROM ${raw(this.table)} ORDER BY policy_id
    `);
    return rows.map((r) => r.policy_id);
  }

  /**
   * Delete superseded rows older than `before` (YYYY-MM-DD, exclusive) for one policy,
   * by batches of keys, at most `maxRows` rows per DELETE. The latest row of every key is never deleted.
   * Returns the number of rows deleted (or that would be, in dry-run).
   */
  async compact(policyId: number, before: string, options: CompactOptions = {}): Promise<number> {
    const { dryRun = false, batchSize = 2000, maxRows = 100_000 } = options;
    if (!(maxRows >= 1)) throw new Error("maxRows must be >= 1");
    const keys = (await this.connection.getClient().query<{ key: string }>(sql`
      SELECT DISTINCT key FROM ${raw(this.table)} WHERE policy_id = ${policyId} ORDER BY key
    `)).rows.map((r) => r.key);

    let total = 0;
    for (let i = 0; i < keys.length; i += batchSize) {
      total += await this.compactKeys(policyId, keys.slice(i, i + batchSize), before, dryRun, maxRows);
    }
    return total;
  }

  private async compactKeys(
    policyId: number,
    keys: string[],
    before: string,
    dryRun: boolean,
    maxRows: number,
  ): Promise<number> {
    // TODO: purge of closed `day` keys by retention period (DPO decision), not enabled.
    const obsolete = sql`
      WITH ranked AS (
        SELECT
          _id,
          datetime,
          row_number() OVER (PARTITION BY key ORDER BY datetime DESC NULLS LAST, updated_at DESC, _id DESC) AS rn_key,
          row_number() OVER (
            PARTITION BY key, datetime::date ORDER BY datetime DESC NULLS LAST, updated_at DESC, _id DESC
          ) AS rn_day,
          -- scope may contain dots: only the trailing ".day.D-M-YYYY" matters (month is zero-indexed)
          regexp_match(key, '\\.day\\.(\\d+)-(\\d+)-(\\d+)$') AS day_parts
        FROM ${raw(this.table)}
        WHERE policy_id = ${policyId} AND key = ANY(${keys}::varchar[])
      )
      SELECT _id FROM ranked
      WHERE datetime < ${before}::date
        AND rn_key > 1
        AND (
          rn_day > 1
          OR (day_parts IS NOT NULL
            AND make_date(day_parts[3]::int, day_parts[2]::int + 1, day_parts[1]::int) < ${before}::date)
        )
    `;

    if (dryRun) {
      const { rows } = await this.connection.getClient().query<{ n: number }>(
        sql`SELECT count(*) AS n FROM (${obsolete}) o`,
      );
      return rows[0].n;
    }

    // Kept rows (latest per key or day) never match: any subset deleted leaves them unchanged.
    let total = 0;
    let n: number;
    do {
      const { rows } = await this.connection.getClient().query<{ n: number }>(sql`
        WITH deleted AS (
          DELETE FROM ${raw(this.table)}
          WHERE policy_id = ${policyId} AND _id IN (SELECT _id FROM (${obsolete}) o LIMIT ${maxRows})
          RETURNING 1
        )
        SELECT count(*) AS n FROM deleted
      `);
      n = rows[0].n;
      total += n;
    } while (n >= maxRows);
    return total;
  }
}
