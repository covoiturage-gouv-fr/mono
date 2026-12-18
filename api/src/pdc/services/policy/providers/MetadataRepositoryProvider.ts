import { provider } from "../../../../ilos/common/meta.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { raw } from "../../../../lib/pg/sql.ts";
import type { SerializedStoredMetadataInterface } from "../interfaces/engine/MetadataInterface.ts";
import { MetadataRepositoryProviderInterfaceResolver } from "../interfaces/providers/MetadataRepositoryProviderInterface.ts";

export class MetadataRepositoryProvider implements MetadataRepositoryProviderInterfaceResolver {
  static readonly ilos = provider({
    identifier: MetadataRepositoryProviderInterfaceResolver,
  });
  static readonly inject = [PostgresConnection] as const;

  protected connection: PostgresConnection;
  public readonly table = "policy.policy_metas";

  constructor(connection: PostgresConnection) {
    this.connection = connection;
  }

  async get(policyId: number, keys: string[], datetime?: Date): Promise<SerializedStoredMetadataInterface[]> {
    if (!keys.length) return [];
    // latest row per key, all keys in one round trip
    const { rows } = await this.connection.getClient().query<SerializedStoredMetadataInterface>(sql`
      SELECT DISTINCT ON (key) datetime, policy_id, key, value FROM ${raw(this.table)}
      WHERE policy_id = ${policyId}
        AND key = ANY(${keys}::varchar[])
        ${datetime ? sql`AND datetime <= ${datetime}` : sql``}
      ORDER BY key, datetime DESC, updated_at DESC, _id DESC
    `);
    const byKey = new Map(rows.map((r) => [r.key, r]));
    return keys.flatMap((k) => byKey.get(k) ?? []);
  }

  async set(data: SerializedStoredMetadataInterface[]): Promise<void> {
    const args: [number[], string[], number[], Date[]] = data.reduce(
      ([policyIds, keys, vals, dates], i) => {
        policyIds.push(i.policy_id);
        keys.push(i.key);
        vals.push(i.value);
        dates.push(i.datetime);
        return [policyIds, keys, vals, dates];
      },
      [[], [], [], []] as [number[], string[], number[], Date[]],
    );

    const [ids, keys, vals, dates] = args;
    const query = sql`
      INSERT INTO ${raw(this.table)} (policy_id, key, value, datetime)
      SELECT * FROM UNNEST(
        ${ids}::int[],
        ${keys}::varchar[],
        ${vals}::bigint[],
        ${dates}::timestamp[]
      )
    `;

    await this.connection.getClient().query(query);
  }

  async delete(policyId: number, from?: Date): Promise<void> {
    await this.connection.getClient().query(sql`
      DELETE FROM ${raw(this.table)}
      WHERE policy_id = ${policyId}
      ${from ? sql`AND datetime >= ${from}` : sql``}
    `);
  }
}
