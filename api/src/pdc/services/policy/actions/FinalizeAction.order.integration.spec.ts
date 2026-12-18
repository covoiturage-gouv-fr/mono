import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import sql from "#/lib/pg/sql.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import { PerimeterRepositoryProvider } from "#/pdc/services/territory/providers/PerimeterRepositoryProvider.ts";
import { IncentiveRepositoryProvider } from "../providers/IncentiveRepositoryProvider.ts";
import { MetadataRepositoryProvider } from "../providers/MetadataRepositoryProvider.ts";
import { PolicyRepositoryProvider } from "../providers/PolicyRepositoryProvider.ts";
import { TerritoryRepositoryProvider } from "../providers/TerritoryRepositoryProvider.ts";
import { TripRepositoryProvider } from "../providers/TripRepositoryProvider.ts";
import { SimulationRepositoryProvider } from "../simulation/SimulationRepositoryProvider.ts";
import { SimulationService } from "../simulation/SimulationService.ts";
import { ApplyAction } from "./ApplyAction.ts";
import { FinalizeAction } from "./FinalizeAction.ts";

// la_rochelle_2026: BlaBlaCar Daily, 5-70 km, 6 trips per driver and per day, aom 241700434
const BLABLACAR_DAILY_UUID = "0b361f5b-4651-45f1-8f59-5952d5e745fd";
const LA_ROCHELLE_AOM = "241700434";
const [IN_1, IN_2] = ["17300", "17400"];

describe("campaign:apply + finalize on trips sharing a start_datetime", () => {
  let db: DbContext;
  let operatorId: number;
  let policyId: number;
  const { before, after } = makeDbBeforeAfter();
  const from = new Date("2026-03-01T00:00:00Z");
  const to = new Date("2026-03-04T00:00:00Z");

  async function insertCarpool(_id: number, journey: string, datetime: string) {
    const client = db.connection.getClient();
    await client.query(sql`
      INSERT INTO carpool_v2.carpools (
        _id, operator_id, operator_journey_id, operator_class, start_datetime, start_position, end_datetime,
        end_position, distance, driver_identity_key, driver_revenue, passenger_identity_key, passenger_seats,
        passenger_contribution
      ) VALUES (
        ${_id}, ${operatorId}, ${journey}, 'C', ${datetime}::timestamptz,
        ST_SetSRID(ST_MakePoint(1.1, 46.1), 4326)::geography, ${datetime}::timestamptz + interval '20 minutes',
        ST_SetSRID(ST_MakePoint(1.2, 46.2), 4326)::geography, 15000, 'driver-1', 200, ${"passenger-" + journey}, 1, 100
      )
    `);
    await client.query(sql`
      INSERT INTO carpool_v2.geo (carpool_id, start_geo_code, end_geo_code) VALUES (${_id}, ${IN_1}, ${IN_2})
    `);
    await client.query(sql`
      INSERT INTO carpool_v2.status (carpool_id, acquisition_status) VALUES (${_id}, 'processed')
    `);
  }

  beforeAll(async () => {
    db = await before();
    const client = db.connection.getClient();
    for (const arr of [IN_1, IN_2]) {
      await client.query(sql`
        INSERT INTO geo.perimeters (id, year, centroid, geom, geom_simple, arr, com, epci, dep, reg, country, aom)
        VALUES (
          ${Number(arr)}, 2026,
          ST_GeomFromText('POINT(1 46)', 4326),
          ST_GeomFromText('MULTIPOLYGON(((1 46, 1 47, 2 47, 2 46, 1 46)))', 4326),
          ST_GeomFromText('MULTIPOLYGON(((1 46, 1 47, 2 47, 2 46, 1 46)))', 4326),
          ${arr}, ${arr}, ${"2" + arr}, '17', '75', 'XXXXX', ${LA_ROCHELLE_AOM}
        )
      `);
    }

    const { rows: operators } = await client.query<{ _id: number }>(sql`
      SELECT _id FROM operator.operators WHERE uuid = ${BLABLACAR_DAILY_UUID}::uuid
    `);
    operatorId = operators[0]?._id ?? (await client.query<{ _id: number }>(sql`
      INSERT INTO operator.operators (_id, name, legal_name, siret, uuid)
      VALUES (9001, 'BBC Daily', 'BBC Daily', '12345678900011', ${BLABLACAR_DAILY_UUID}::uuid)
      RETURNING _id
    `)).rows[0]._id;

    await client.query(sql`
      INSERT INTO territory.territory_group (_id, company_id, name) VALUES (9001, 1, 'Order test')
    `);
    await client.query(sql`
      INSERT INTO territory.territory_perimeters (territory_id, version, arr, valid_from)
      VALUES (9001, 1, ${[IN_1, IN_2]}::varchar[], '2026-01-01T00:00:00Z')
    `);
    policyId = (await client.query<{ _id: number }>(sql`
      INSERT INTO policy.policies (_id, territory_id, start_date, end_date, name, status, handler, max_amount)
      VALUES (9001, 9001, '2026-01-01T00:00:00Z', '2027-01-01T00:00:00Z', 'Order test', 'active',
        'la_rochelle_2026', 21000000)
      RETURNING _id
    `)).rows[0]._id;

    // 5 trips, then 2 at the same time: the daily limit of 6 funds only one of them
    for (let i = 0; i < 5; i++) {
      await insertCarpool(930001 + i, `day-${i}`, `2026-03-02T07:0${i}:00Z`);
    }
    // inserted in the reverse order of their _id
    await insertCarpool(930011, "tie-late-id", "2026-03-02T07:30:00Z");
    await insertCarpool(930010, "tie-early-id", "2026-03-02T07:30:00Z");
  });

  afterAll(async () => {
    await after(db);
  });

  const funded = async () => {
    const { rows } = await db.connection.getClient().query<{ operator_journey_id: string; amount: number }>(sql`
      SELECT operator_journey_id, amount FROM policy.incentives
      WHERE policy_id = ${policyId} AND operator_journey_id LIKE 'tie-%'
      ORDER BY operator_journey_id
    `);
    return rows.map((r) => [r.operator_journey_id, r.amount > 0]);
  };

  it("funds the trip with the lowest carpool _id, run after run", async () => {
    const policyRepository = new PolicyRepositoryProvider(db.connection);
    const incentiveRepository = new IncentiveRepositoryProvider(db.connection);
    const tripRepository = new TripRepositoryProvider(db.connection);
    const territoryRepository = new TerritoryRepositoryProvider(db.connection);
    const apply = new ApplyAction(policyRepository, incentiveRepository, tripRepository, territoryRepository);
    const finalize = new FinalizeAction(
      policyRepository,
      incentiveRepository,
      new MetadataRepositoryProvider(db.connection),
      {} as never,
      {} as never,
    );

    const expected = [["tie-early-id", true], ["tie-late-id", false]];
    for (let run = 0; run < 5; run++) {
      await db.connection.getClient().query(sql`DELETE FROM policy.incentives WHERE policy_id = ${policyId}`);
      await db.connection.getClient().query(sql`DELETE FROM policy.policy_metas WHERE policy_id = ${policyId}`);
      await apply.processPolicy(policyId, from, to, true);
      await finalize.finalizeRange(from, to);
      assert.deepStrictEqual(await funded(), expected, `run ${run}`);
    }

    const simulation = new SimulationService(
      policyRepository,
      tripRepository,
      territoryRepository,
      new PerimeterRepositoryProvider(db.connection),
      new SimulationRepositoryProvider(db.connection),
      {} as never,
      {} as never,
    );
    const rows = await simulation.simulate({ policy_id: policyId, from, to });
    assert.deepStrictEqual(
      rows.filter((r) => r.operator_journey_id.startsWith("tie-"))
        .sort((a, b) => a.operator_journey_id.localeCompare(b.operator_journey_id))
        .map((r) => [r.operator_journey_id, (r.simulated_final_amount ?? 0) > 0]),
      expected,
    );
  });
});
