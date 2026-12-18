import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import { cursor as openCursor } from "#/ilos/connection-postgres/index.ts";
import sql, { empty } from "#/lib/pg/sql.ts";
import { insertableCarpool } from "#/pdc/providers/carpool/mocks/database/carpool.ts";
import { CarpoolRepository } from "#/pdc/providers/carpool/repositories/CarpoolRepository.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/dbMacro.ts";
import type { CarpoolInterface } from "../interfaces/index.ts";
import { TripRepositoryProvider } from "./TripRepositoryProvider.ts";

// Reference: findTripByGeo resolving start/end with geo.get_latest_millesime_or + geo.get_by_code.
function referenceQuery(coms: string[], from: Date, to: Date, override: boolean, policy_id?: number) {
  const overrideJoin = override ? empty : sql`
    LEFT JOIN policy.incentives pi
      ON cc.operator_journey_id = pi.operator_journey_id
      AND cc.operator_id = pi.operator_id
      AND pi.policy_id = ${policy_id}::int
  `;
  const overrideFilter = override ? empty : sql`AND pi._id IS NULL`;
  return sql`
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
      row_to_json(geo.get_by_code(
        co.start_geo_code::varchar, geo.get_latest_millesime_or(EXTRACT(year FROM cc.start_datetime)::smallint)
      )) as start,
      row_to_json(geo.get_by_code(
        co.end_geo_code::varchar, geo.get_latest_millesime_or(EXTRACT(year FROM cc.start_datetime)::smallint)
      )) as end,
      ST_X(cc.start_position::geometry)::numeric as start_lon,
      ST_Y(cc.start_position::geometry)::numeric as start_lat,
      ST_X(cc.end_position::geometry)::numeric as end_lon,
      ST_Y(cc.end_position::geometry)::numeric as end_lat,
      (
        SELECT coalesce(json_agg(json_build_object('siret', oi.siret, 'amount', oi.amount) ORDER BY oi.idx), '[]')
        FROM carpool_v2.operator_incentives oi
        WHERE oi.carpool_id = cc._id
      ) as operator_incentives
    FROM carpool_v2.carpools cc
    JOIN carpool_v2.geo co ON co.carpool_id = cc._id
    JOIN operator.operators oo ON oo._id = cc.operator_id
    JOIN carpool_v2.status cs ON cs.carpool_id = cc._id
    ${overrideJoin}
    WHERE
      cc.start_datetime >= ${from}::timestamp
      AND cc.start_datetime < ${to}::timestamp
      AND (co.start_geo_code = ANY(${coms}::varchar[]) OR co.end_geo_code = ANY(${coms}::varchar[]))
      ${overrideFilter}
    ORDER BY cc.start_datetime ASC
  `;
}

// [year, arr, com, label]: label goes to l_arr and l_country to tell the rows apart
const PERIMETERS: Array<[number, string, string, string]> = [
  [2022, "91001", "91001", "A-2022"],
  [2022, "91003", "91003", "C-2022"],
  [2022, "99134", "99134", "F-2022"],
  [2022, "99135", "99135", "D-2022-a"],
  [2022, "99135", "99135", "D-2022-b"],
  [2022, "XXXXX", "XXXXX", "FR-2022"],
  [2024, "91001", "91001", "A-2024"],
  [2024, "91002", "91002", "B-2024"],
  [2024, "99134", "99134", "F-2024"],
  [2024, "75101", "75056", "Paris-1-2024"],
  [2024, "97501", "97501", "SPM-2024"],
  [2024, "99136", "99136", "E-2024-a"],
  [2024, "99136", "99136", "E-2024-b"],
];

// [journey, start, start code, end code]
const TRIPS: Array<[string, string, string | null, string | null]> = [
  ["exact-year", "2022-03-01T08:00:00Z", "91001", "91001"],
  ["tie", "2022-03-01T08:00:00Z", "91001", "91003"],
  ["start-unknown", "2022-03-02T08:00:00Z", "91002", "91001"],
  ["fallback-one-side", "2023-05-01T08:00:00Z", "91001", "91003"],
  ["fallback-none", "2023-05-02T08:00:00Z", "91003", "91003"],
  ["com-vs-arr", "2024-01-01T08:00:00Z", "75056", "75101"],
  ["com-foreign", "2024-01-02T08:00:00Z", "97501", "99134"],
  ["dup-2022", "2022-06-01T08:00:00Z", "91001", "99135"],
  ["dup-2024", "2024-06-01T08:00:00Z", "99136", "91002"],
  ["after-max", "2026-01-01T08:00:00Z", "91001", "91002"],
  ["start-null", "2024-07-01T08:00:00Z", null, "91001"],
  ["end-null", "2024-07-02T08:00:00Z", "91001", null],
  ["year-edge", "2023-12-31T23:30:00Z", "91003", "91001"],
  ["france", "2022-01-01T00:00:00Z", "XXXXX", "91001"],
  ["unknown", "2024-08-01T08:00:00Z", "00000", "00000"],
  ["out-of-coms", "2024-08-02T08:00:00Z", "12345", "12345"],
];
const COMS = ["91001", "91002", "91003", "99134", "99135", "99136", "75056", "75101", "97501", "XXXXX", "00000"];

describe("TripRepositoryProvider.findTripByGeo: geo resolution", () => {
  let db: DbContext;
  let repository: TripRepositoryProvider;
  const { before, after } = makeDbBeforeAfter();
  const from = new Date("2022-01-01T00:00:00Z");
  const to = new Date("2027-01-01T00:00:00Z");

  beforeAll(async () => {
    db = await before();
    repository = new TripRepositoryProvider(db.connection);
    const client = db.connection.getClient();
    await client.query(sql`DELETE FROM geo.perimeters`);
    for (const [year, arr, com, label] of PERIMETERS) {
      await client.query(sql`
        INSERT INTO geo.perimeters (year, centroid, geom, geom_simple, l_arr, arr, l_com, com, l_country, country, pop)
        SELECT ${year}::smallint, pt, ST_Multi(ST_Buffer(pt, 0.01)), ST_Multi(ST_Buffer(pt, 0.01)),
          ${label}, ${arr}, ${label}, ${com}, ${label}, ${arr.startsWith("99") ? arr : "XXXXX"}, 100
        FROM (SELECT ST_SetSRID(ST_MakePoint(2.3, 48.8), 4326) AS pt) p
      `);
    }
    const carpools = new CarpoolRepository(db.connection);
    for (const [id, start, startCode, endCode] of TRIPS) {
      const start_datetime = new Date(start);
      const { _id } = await carpools.register({
        ...insertableCarpool,
        operator_journey_id: `geo-${id}`,
        operator_trip_id: `geo-${id}`,
        start_datetime,
        end_datetime: new Date(start_datetime.getTime() + 1800_000),
      });
      await client.query(
        sql`INSERT INTO carpool_v2.status (carpool_id, acquisition_status) VALUES (${_id}, 'processed')`,
      );
      await client.query(sql`
        INSERT INTO carpool_v2.geo (carpool_id, start_geo_code, end_geo_code)
        VALUES (${_id}, ${startCode}, ${endCode})
      `);
    }
  });

  afterAll(async () => {
    await after(db);
  });

  const reference = async (batchSize: number, override: boolean, policy_id?: number) => {
    const batches: CarpoolInterface[][] = [];
    await using cursor = await openCursor<CarpoolInterface>(
      db.connection.getClient(),
      referenceQuery(COMS, from, to, override, policy_id),
    );
    for await (const rows of cursor.read(batchSize)) batches.push(rows);
    return batches;
  };
  const current = async (batchSize: number, override: boolean, policy_id?: number) => {
    const batches: CarpoolInterface[][] = [];
    for await (const rows of repository.findTripByGeo(COMS, from, to, batchSize, override, policy_id)) {
      batches.push(rows);
    }
    return batches;
  };
  const geoRows = (batches: CarpoolInterface[][]) =>
    batches.flat().filter((r) => r.operator_journey_id.startsWith("geo-"));
  // ties on start_datetime have no defined order: compare them sorted by journey id
  const byDatetimeThenId = (rows: CarpoolInterface[]) =>
    [...rows].sort((a, b) =>
      a.datetime.getTime() - b.datetime.getTime() || a.operator_journey_id.localeCompare(b.operator_journey_id)
    );

  for (const [batchSize, override] of [[2, true], [300, true], [3, false]] as const) {
    it(`matches the function-based resolution (batch ${batchSize}, override ${override})`, async () => {
      const expected = await reference(batchSize, override, 999);
      const actual = await current(batchSize, override, 999);

      assert.deepStrictEqual(actual.map((b) => b.length), expected.map((b) => b.length));
      const [exp, act] = [geoRows(expected), geoRows(actual)];
      assert.deepStrictEqual(act.map((r) => r.datetime), exp.map((r) => r.datetime));
      assert.deepStrictEqual(byDatetimeThenId(act), byDatetimeThenId(exp));
    });
  }

  it("covers the intended cases", async () => {
    const rows = byDatetimeThenId(geoRows(await reference(300, true)));
    const label = (p: unknown) => (p as { l_arr?: string } | null)?.l_arr ?? null;
    const seen = Object.fromEntries(
      rows.map((r) => [r.operator_journey_id.slice(4), [label(r.start), label(r.end)]]),
    );

    assert.deepStrictEqual(seen, {
      "france": ["FR-2022", "A-2022"],
      "exact-year": ["A-2022", "A-2022"],
      "tie": ["A-2022", "C-2022"],
      "start-unknown": [null, "A-2022"],
      "dup-2022": ["A-2022", "D-2022-a"],
      "fallback-one-side": ["A-2024", null],
      "year-edge": [null, "A-2024"],
      "com-vs-arr": [null, "Paris-1-2024"],
      "com-foreign": ["SPM-2024", "F-2024"],
      "dup-2024": ["E-2024-a", "B-2024"],
      "start-null": [null, "A-2024"],
      "end-null": ["A-2024", null],
      "after-max": ["A-2024", "B-2024"],
    });
  });
});
