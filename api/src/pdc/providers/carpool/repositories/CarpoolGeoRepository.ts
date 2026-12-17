import { provider } from "#/ilos/common/index.ts";
import { LegacyPostgresConnection, type PoolClient } from "#/ilos/connection-postgres/index.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import sql, { raw } from "#/lib/pg/sql.ts";
import { DatabaseException } from "#/pdc/providers/carpool/exceptions/DatabaseException.ts";
import type { CarpoolGeo, Id, Position, ProcessGeoCursor, UpsertableCarpoolGeo } from "../interfaces/index.ts";

const log = taggedLogger("[geo]");

export class CarpoolGeoRepository {
  static readonly ilos = provider();
  static readonly inject = [LegacyPostgresConnection] as const;

  protected connection: LegacyPostgresConnection;
  readonly table = "carpool_v2.geo";
  readonly carpoolTable = "carpool_v2.carpools";

  constructor(connection: LegacyPostgresConnection) {
    this.connection = connection;
  }

  async findOne(carpool_id: Id, client?: PoolClient): Promise<CarpoolGeo | null> {
    const cl = client ?? (await this.connection.getClient().connect());
    try {
      const result = await cl.query<CarpoolGeo>(sql`
        SELECT _id, carpool_id, start_geo_code, end_geo_code, errors
        FROM ${raw(this.table)}
        WHERE carpool_id = ${carpool_id}
      `);

      return result.rows[0] ?? null;
    } catch (e) {
      log.error("find carpool geo", { carpool_id, error: errorCode(e) });
      throw new DatabaseException((e as Error).message);
    } finally {
      if (!client) {
        cl.release();
      }
    }
  }

  async findProcessable(
    search: { limit: number; from: Date; to: Date; failedOnly?: boolean; after?: ProcessGeoCursor },
    client: PoolClient,
  ): Promise<Array<{ carpool_id: Id; start_datetime: Date; start: Position; end: Position }>> {
    const failedOnlyClause = !search.failedOnly
      ? raw(` AND cg._id IS NULL`)
      : raw(` AND ( cg.start_geo_code IS NULL OR cg.end_geo_code IS NULL )`);
    const afterClause = search.after
      ? sql`AND (cc.start_datetime, cc._id) > (${search.after.start_datetime}, ${search.after._id})`
      : raw("");

    const query = sql`
        SELECT 
          cc._id,
          cc.start_datetime,
          ST_X(cc.start_position::geometry)::numeric as start_lon,
          ST_Y(cc.start_position::geometry)::numeric as start_lat,
          ST_X(cc.end_position::geometry)::numeric as end_lon,
          ST_Y(cc.end_position::geometry)::numeric as end_lat
        FROM ${raw(this.carpoolTable)} cc
        LEFT JOIN ${raw(this.table)} cg
          ON cg.carpool_id = cc._id
        WHERE 
          cc.start_datetime >= ${search.from} AND
          cc.start_datetime < ${search.to}
          ${failedOnlyClause}
          ${afterClause}
        ORDER BY cc.start_datetime, cc._id
        LIMIT ${search.limit}
    `;

    const result = await client.query(query);

    return result.rows.map((r) => ({
      carpool_id: r._id,
      start_datetime: r.start_datetime,
      start: {
        lat: parseFloat(r.start_lat),
        lon: parseFloat(r.start_lon),
      },
      end: {
        lat: parseFloat(r.end_lat),
        lon: parseFloat(r.end_lon),
      },
    }));
  }

  public async upsert(data: UpsertableCarpoolGeo, client: PoolClient): Promise<void> {
    const sqlQuery = sql`
      INSERT INTO ${raw(this.table)} (
        carpool_id, start_geo_code, end_geo_code, errors
      ) VALUES (
        ${data.carpool_id},
        ${"start_geo_code" in data ? data.start_geo_code : null},
        ${"end_geo_code" in data ? data.end_geo_code : null},
        ${JSON.stringify("error" in data ? [data.error] : [])}
      )
      ON CONFLICT (carpool_id)
      DO UPDATE
      SET
        start_geo_code = excluded.start_geo_code,
        end_geo_code = excluded.end_geo_code,
        errors = excluded.errors::jsonb
    `;
    await client.query(sqlQuery);
  }

  public async delete(carpool_id: Id, client?: PoolClient): Promise<void> {
    const cl = client ?? (await this.connection.getClient().connect());
    try {
      await cl.query(sql`
        DELETE FROM ${raw(this.table)}
        WHERE carpool_id = ${carpool_id}
      `);
    } catch (e) {
      log.error("delete carpool geo", { carpool_id, error: errorCode(e) });
      throw new DatabaseException((e as Error).message);
    } finally {
      if (!client) {
        cl.release();
      }
    }
  }
}
