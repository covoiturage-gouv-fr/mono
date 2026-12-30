import pg from "pg";
import sql, { type Sql } from "#/lib/pg/sql.ts";
import { ADMIN_EMAIL, ADMIN_PASSWORD, TERRITORY_IDFM_ID } from "../config.ts";
import { API } from "./API.ts";
import { env } from "./config.ts";
import { faker } from "./faker.ts";

// Communes du jeu de test (db/seeds/geo.csv), dans le périmètre du territoire 1.
export const MASSY = { arr: "91377", lat: 48.7264, lon: 2.2769 };
export const PALAISEAU = { arr: "91477", lat: 48.715, lon: 2.2287 };

/** 1,50 € par passager à partir de 5 km, classe C, sans condition d'AOM */
export const HANDLER = "grand_poitiers_2026";
// Les handlers ne reconnaissent un opérateur qu'à son UUID (OperatorsEnum).
const OPERATOR_UUID = "0b361f5b-4651-45f1-8f59-5952d5e745fd";

type Campaign = { start: string | Date; end: string | Date; handler?: string; max_amount?: number; deleted?: boolean };
type Carpool = { start: string; end_arr?: string };
export type Incentive = { operator_journey_id: string; result: number; amount: number; status: string };

/** Own operator, campaigns and journeys, written in the database of the stack */
export class CampaignFixtures {
  readonly admin = new API();
  operator_id = 0;
  #policies: number[] = [];
  #pool: pg.Pool;

  constructor() {
    const connectionString = env("APP_POSTGRES_URL");
    if (!["localhost", "127.0.0.1", "postgres"].includes(new URL(connectionString).hostname)) {
      throw new Error("APP_POSTGRES_URL is not the local e2e stack");
    }
    this.#pool = new pg.Pool({ connectionString, max: 1 });
  }

  async query<T extends pg.QueryResultRow>(query: Sql): Promise<T[]> {
    return (await this.#pool.query<T>(query)).rows;
  }

  async setup(): Promise<void> {
    await this.admin.callback(ADMIN_EMAIL, ADMIN_PASSWORD);
    const res = await this.admin.post<{ id: number }>("/v3/dashboard/operator", {
      name: `campaigns ${faker.string.alphanumeric(8)}`,
      siret: faker.extra.siret(),
    });
    if (!res.ok) throw new Error(`operator not created: ${res.status}`);
    this.operator_id = res.body.id;
    await this.query(sql`UPDATE operator.operators SET uuid = ${OPERATOR_UUID}::uuid WHERE _id = ${this.operator_id}`);
  }

  async campaign({ start, end, handler = HANDLER, max_amount = 1000_00, deleted = false }: Campaign): Promise<number> {
    const [{ _id }] = await this.query<{ _id: number }>(sql`
      INSERT INTO policy.policies (territory_id, start_date, end_date, name, status, handler, max_amount, deleted_at)
      VALUES (
        ${TERRITORY_IDFM_ID}, ${start}, ${end}, 'e2e campaigns', 'active', ${handler}, ${max_amount},
        ${deleted ? start : null}
      )
      RETURNING _id
    `);
    this.#policies.push(_id);
    return _id;
  }

  /** Processed 10 km journey from Massy, one passenger: 1,50 € */
  async carpool({ start, end_arr = PALAISEAU.arr }: Carpool): Promise<string> {
    const operator_journey_id = faker.string.uuid();
    await this.query(sql`
      WITH carpool AS (
        INSERT INTO carpool_v2.carpools (
          operator_id, operator_journey_id, operator_trip_id, operator_class, distance,
          start_datetime, start_position, end_datetime, end_position,
          driver_identity_key, driver_revenue,
          passenger_identity_key, passenger_over_18, passenger_seats, passenger_contribution
        ) VALUES (
          ${this.operator_id}, ${operator_journey_id}, ${faker.string.uuid()}, 'C', 10000,
          ${start}::timestamptz, ST_SetSRID(ST_MakePoint(${MASSY.lon}, ${MASSY.lat}), 4326),
          ${start}::timestamptz + interval '15 minutes',
          ST_SetSRID(ST_MakePoint(${PALAISEAU.lon}, ${PALAISEAU.lat}), 4326),
          ${faker.string.alphanumeric(64)}, 100, ${faker.string.alphanumeric(64)}, true, 1, 100
        )
        RETURNING _id
      ), geo AS (
        INSERT INTO carpool_v2.geo (carpool_id, start_geo_code, end_geo_code)
        SELECT _id, ${MASSY.arr}, ${end_arr} FROM carpool
      )
      INSERT INTO carpool_v2.status (carpool_id, acquisition_status, fraud_status, anomaly_status)
      SELECT _id, 'processed', 'passed', 'passed' FROM carpool
    `);
    return operator_journey_id;
  }

  async incentives(policy_id: number): Promise<Incentive[]> {
    return await this.query<Incentive>(sql`
      SELECT operator_journey_id, result, amount, status::text
      FROM policy.incentives WHERE policy_id = ${policy_id} ORDER BY datetime
    `);
  }

  async teardown(): Promise<void> {
    try {
      if (!this.operator_id) return;
      const carpools = sql`(SELECT _id FROM carpool_v2.carpools WHERE operator_id = ${this.operator_id})`;
      await this.query(sql`DELETE FROM policy.incentives WHERE policy_id = ANY(${this.#policies}::int[])`);
      await this.query(sql`DELETE FROM policy.policy_metas WHERE policy_id = ANY(${this.#policies}::int[])`);
      await this.query(sql`DELETE FROM policy.policies WHERE _id = ANY(${this.#policies}::int[])`);
      await this.query(sql`DELETE FROM carpool_v2.operator_incentives WHERE carpool_id IN ${carpools}`);
      await this.query(sql`DELETE FROM carpool_v2.requests WHERE carpool_id IN ${carpools}`);
      await this.query(sql`DELETE FROM carpool_v2.status WHERE carpool_id IN ${carpools}`);
      await this.query(sql`DELETE FROM carpool_v2.geo WHERE carpool_id IN ${carpools}`);
      await this.query(sql`DELETE FROM carpool_v2.carpools WHERE operator_id = ${this.operator_id}`);
      // Par l'API : révoque aussi les clés de l'opérateur dans Dex.
      await this.admin.delete(`/v3/dashboard/operator/${this.operator_id}`);
      await this.query(sql`DELETE FROM operator.operators WHERE _id = ${this.operator_id}`);
    } finally {
      await this.#pool.end();
    }
  }
}
