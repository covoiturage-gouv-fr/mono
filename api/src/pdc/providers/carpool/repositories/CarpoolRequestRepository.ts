import { provider } from "#/ilos/common/index.ts";
import { type PoolClient, PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { join, raw } from "#/lib/pg/sql.ts";
import { DatabaseException } from "../exceptions/DatabaseException.ts";
import type { Id, InsertableCarpoolRequest, WrittenCarpoolRequest } from "../interfaces/index.ts";

export class CarpoolRequestRepository {
  static readonly ilos = provider();
  static readonly inject = [PostgresConnection] as const;

  protected connection: PostgresConnection;
  readonly table = "carpool_v2.requests";

  constructor(connection: PostgresConnection) {
    this.connection = connection;
  }

  public async save(
    data: InsertableCarpoolRequest,
    client?: PoolClient,
  ): Promise<WrittenCarpoolRequest> {
    const cl = client ?? this.connection.getClient();
    const sqlQuery = sql`
      INSERT INTO ${raw(this.table)} (
        carpool_id, operator_id, operator_journey_id, payload, api_version, ${
      raw(
        "created_at" in data ? "created_at, " : "",
      )
    } cancel_code, cancel_message
      ) VALUES (
        ${
      join([
        data.carpool_id,
        data.operator_id,
        data.operator_journey_id,
        "payload" in data ? JSON.stringify(data.payload) : null,
        data.api_version,
        ...("created_at" in data ? [data.created_at] : []),
        "cancel_code" in data ? data.cancel_code : null,
        "cancel_message" in data ? data.cancel_message : null,
      ])
    }
      )
      RETURNING _id, created_at
    `;
    const result = await cl.query<WrittenCarpoolRequest>(sqlQuery);
    const request = result.rows.pop();
    if (!request) {
      throw new DatabaseException();
    }
    return request;
  }

  /** Rejeu shadow : une requête est identifiée par sa date de réception d'origine. */
  public async exists(
    data: { operator_id: Id; operator_journey_id: string; created_at: Date | string },
    client?: PoolClient,
  ): Promise<boolean> {
    const cl = client ?? this.connection.getClient();
    const { rows } = await cl.query<{ found: boolean }>(sql`
      SELECT EXISTS (
        SELECT 1 FROM ${raw(this.table)}
        WHERE operator_id = ${data.operator_id}
          AND operator_journey_id = ${data.operator_journey_id}
          AND created_at = ${data.created_at}::timestamptz
      ) AS found
    `);
    return rows[0]?.found === true;
  }
}
