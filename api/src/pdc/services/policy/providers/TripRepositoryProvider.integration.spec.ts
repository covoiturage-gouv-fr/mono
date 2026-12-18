import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import sql from "#/lib/pg/sql.ts";
import { insertableCarpool } from "#/pdc/providers/carpool/mocks/database/carpool.ts";
import { CarpoolRepository } from "#/pdc/providers/carpool/repositories/CarpoolRepository.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/dbMacro.ts";
import type { CarpoolInterface } from "../interfaces/index.ts";
import { TripRepositoryProvider } from "./TripRepositoryProvider.ts";

describe("TripRepositoryProvider", () => {
  let db: DbContext;
  let repository: TripRepositoryProvider;
  const { before, after } = makeDbBeforeAfter();

  beforeAll(async () => {
    db = await before();
    repository = new TripRepositoryProvider(db.connection);
  });

  afterAll(async () => {
    await after(db);
  });

  it("findTripByGeo compiles the operator incentives subquery against the real schema", async () => {
    const batches: CarpoolInterface[][] = [];
    for await (
      const rows of repository.findTripByGeo(
        ["99999"],
        new Date("2099-01-01T00:00:00Z"),
        new Date("2099-02-01T00:00:00Z"),
      )
    ) {
      batches.push(rows);
    }
    assert.deepStrictEqual(batches, []);
  });

  it("findTripByGeo resolves start/end on the trip millesime, else the latest one", async () => {
    const carpools = new CarpoolRepository(db.connection);
    const trip = async (id: string, start: string, codes: [string, string]) => {
      const start_datetime = new Date(start);
      const { _id } = await carpools.register({
        ...insertableCarpool,
        operator_journey_id: id,
        operator_trip_id: id,
        start_datetime,
        end_datetime: new Date(start_datetime.getTime() + 1800_000),
      });
      await db.connection.getClient().query(sql`
        INSERT INTO carpool_v2.status (carpool_id, acquisition_status) VALUES (${_id}, 'processed');
      `);
      await db.connection.getClient().query(sql`
        INSERT INTO carpool_v2.geo (carpool_id, start_geo_code, end_geo_code) VALUES (${_id}, ${codes[0]}, ${codes[1]})
      `);
    };
    // seeds: millesime 2021 only; 00000 is not a known arr
    await trip("geo-both", "2021-06-01T08:00:00Z", ["91471", "91477"]);
    await trip("geo-end-only", "2024-06-01T08:00:00Z", ["00000", "91477"]);
    await trip("geo-none", "2024-06-02T08:00:00Z", ["00000", "00000"]);

    const rows: CarpoolInterface[] = [];
    for await (
      const batch of repository.findTripByGeo(
        ["91471", "91477", "00000"],
        new Date("2021-01-01T00:00:00Z"),
        new Date("2025-01-01T00:00:00Z"),
      )
    ) {
      rows.push(...batch.filter((r) => r.operator_journey_id.startsWith("geo-")));
    }

    assert.deepStrictEqual(rows.map((r) => r.operator_journey_id), ["geo-both", "geo-end-only"]);
    // start/end carry the whole perimeter row, wider than TerritoryCodeInterface
    const [both, endOnly] = rows as unknown as Array<
      { start: Record<string, unknown> | null; end: Record<string, unknown> }
    >;
    assert.deepStrictEqual([both.start?.arr, both.start?.year, both.end?.arr, both.end?.com], [
      "91471",
      2021,
      "91477",
      "91477",
    ]);
    assert.strictEqual(both.start?.l_arr, "Orsay");
    assert.strictEqual(endOnly.start, null);
    assert.deepStrictEqual([endOnly.end.arr, endOnly.end.year], ["91477", 2021]);
  });

  it("findTripByGeo breaks start_datetime ties by carpool _id", async () => {
    const client = db.connection.getClient();
    // inserted in the reverse order of their _id
    for (const [id, journey] of [[910002, "tie-b"], [910001, "tie-a"]] as const) {
      await client.query(sql`
        INSERT INTO carpool_v2.carpools (
          _id, operator_id, operator_journey_id, operator_trip_id, operator_class, start_datetime, start_position,
          end_datetime, end_position, distance, driver_identity_key, driver_revenue, passenger_identity_key,
          passenger_seats, passenger_contribution
        ) VALUES (
          ${id}, ${insertableCarpool.operator_id}, ${journey}, ${journey}, 'C', '2021-07-01T08:00:00Z',
          ST_SetSRID(ST_MakePoint(2.2, 48.7), 4326)::geography, '2021-07-01T08:30:00Z',
          ST_SetSRID(ST_MakePoint(2.3, 48.7), 4326)::geography, 15000, 'driver', 200, ${"passenger-" + journey}, 1, 100
        )
      `);
      await client.query(
        sql`INSERT INTO carpool_v2.status (carpool_id, acquisition_status) VALUES (${id}, 'processed')`,
      );
      await client.query(sql`
        INSERT INTO carpool_v2.geo (carpool_id, start_geo_code, end_geo_code) VALUES (${id}, '91471', '91477')
      `);
    }

    const journeys: string[] = [];
    for await (
      const batch of repository.findTripByGeo(
        ["91471"],
        new Date("2021-07-01T00:00:00Z"),
        new Date("2021-07-02T00:00:00Z"),
        1,
      )
    ) {
      journeys.push(...batch.map((r) => r.operator_journey_id));
    }
    assert.deepStrictEqual(journeys, ["tie-a", "tie-b"]);
  });
});
