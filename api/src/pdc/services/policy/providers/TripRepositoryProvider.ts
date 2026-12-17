import { provider } from "#/ilos/common/index.ts";
import { cursor as openCursor, PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { empty, raw } from "#/lib/pg/sql.ts";
import {
  type CarpoolInterface,
  type PolicyInterface,
  TripRepositoryProviderInterfaceResolver,
} from "../interfaces/index.ts";

export class TripRepositoryProvider implements TripRepositoryProviderInterfaceResolver {
  static readonly ilos = provider({
    identifier: TripRepositoryProviderInterfaceResolver,
  });
  static readonly inject = [PostgresConnection] as const;

  protected pgConnection: PostgresConnection;
  public readonly table = "carpool_v2.carpools";
  public readonly geoTable = "carpool_v2.geo";
  public readonly statusTable = "carpool_v2.status";
  public readonly operatorTable = "operator.operators";
  public readonly incentiveTable = "policy.incentives";
  public readonly operatorIncentiveTable = "carpool_v2.operator_incentives";
  public readonly getArrRangeFunction = "territory.get_arr_range";

  constructor(pgConnection: PostgresConnection) {
    this.pgConnection = pgConnection;
  }

  async *findTripByGeo(
    coms: string[],
    from: Date,
    to: Date,
    batchSize = 300,
    override = true,
    policy_id?: number,
  ): AsyncGenerator<CarpoolInterface[], void, void> {
    const overrideJoin = override ? empty : sql`
      LEFT JOIN ${raw(this.incentiveTable)} pi
        ON
          cc.operator_journey_id = pi.operator_journey_id
          AND cc.operator_id = pi.operator_id
          AND pi.policy_id = ${policy_id}::int
    `;
    const overrideFilter = override ? empty : sql`AND pi._id IS NULL`;

    const query = sql`
      SELECT
        oo.uuid as operator_uuid,
        oo.siret as operator_siret,
        cc.operator_trip_id,
        cc.operator_id,
        cc.operator_journey_id,
        cc.operator_class,
        cc.passenger_contribution,
        cc.passenger_identity_key,
        cc.passenger_travelpass_user_id IS NOT NULL as passenger_has_travel_pass,
        cc.passenger_over_18 as passenger_is_over_18,
        cc.passenger_seats as seats,
        cc.driver_revenue,
        cc.driver_identity_key,
        cc.driver_travelpass_user_id IS NOT NULL as driver_has_travel_pass,
        cc.start_datetime as datetime,
        cc.distance,
        row_to_json(
          geo.get_by_code(
            co.start_geo_code::varchar,
            geo.get_latest_millesime_or(EXTRACT(year FROM cc.start_datetime)::smallint)
          )
        ) as start,
        row_to_json(
          geo.get_by_code(
            co.end_geo_code::varchar,
            geo.get_latest_millesime_or(EXTRACT(year FROM cc.start_datetime)::smallint)
          )
        ) as end,
        ST_X(cc.start_position::geometry)::numeric as start_lon,
        ST_Y(cc.start_position::geometry)::numeric as start_lat,
        ST_X(cc.end_position::geometry)::numeric as end_lon,
        ST_Y(cc.end_position::geometry)::numeric as end_lat,
        (
          SELECT coalesce(json_agg(json_build_object('siret', oi.siret, 'amount', oi.amount) ORDER BY oi.idx), '[]')
          FROM ${raw(this.operatorIncentiveTable)} oi
          WHERE oi.carpool_id = cc._id
        ) as operator_incentives
      FROM ${raw(this.table)} cc
      JOIN ${raw(this.geoTable)} co
        ON co.carpool_id = cc._id
      JOIN ${raw(this.operatorTable)} oo
        ON oo._id = cc.operator_id
      JOIN ${raw(this.statusTable)} cs
        ON cs.carpool_id = cc._id
      ${overrideJoin}
      WHERE
        cc.start_datetime >= ${from}::timestamp
        AND cc.start_datetime < ${to}::timestamp
        AND (
          co.start_geo_code = ANY(${coms}::varchar[])
          OR co.end_geo_code = ANY(${coms}::varchar[])
        )
        ${overrideFilter}
      ORDER BY cc.start_datetime ASC
    `;
    // TODO status

    await using cursor = await openCursor<CarpoolInterface>(this.pgConnection.getClient(), query);
    for await (const rows of cursor.read(batchSize)) {
      yield rows;
    }
  }

  async *findTripByPolicy(
    policy: PolicyInterface,
    from: Date,
    to: Date,
    batchSize = 100,
    override = false,
    arr?: string[],
  ): AsyncGenerator<CarpoolInterface[], void, void> {
    // an explicit arr list replaces the stored perimeter (simulation)
    if (arr) {
      yield* this.findTripByGeo(arr, from, to, batchSize, override, policy._id);
      return;
    }

    const { rows } = await this.pgConnection.getClient().query<{ arr: string }>(sql`
      SELECT arr FROM ${raw(this.getArrRangeFunction)}(
        ${policy.territory_id}::int, ${from}::timestamptz, ${to}::timestamptz
      )
    `);

    yield* this.findTripByGeo(rows.map((r) => r.arr), from, to, batchSize, override, policy._id);
  }
}
