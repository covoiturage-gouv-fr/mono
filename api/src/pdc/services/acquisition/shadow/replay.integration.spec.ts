import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import type pg from "pg";
import sql from "#/lib/pg/sql.ts";
import { GeoProvider } from "#/pdc/providers/geo/index.ts";
import { CarpoolAcquisitionService } from "#/pdc/providers/carpool/index.ts";
import { insertableCarpool } from "#/pdc/providers/carpool/mocks/database/carpool.ts";
import { CarpoolGeoRepository } from "#/pdc/providers/carpool/repositories/CarpoolGeoRepository.ts";
import { CarpoolLookupRepository } from "#/pdc/providers/carpool/repositories/CarpoolLookupRepository.ts";
import { CarpoolRepository } from "#/pdc/providers/carpool/repositories/CarpoolRepository.ts";
import { CarpoolRequestRepository } from "#/pdc/providers/carpool/repositories/CarpoolRequestRepository.ts";
import { CarpoolStatusRepository } from "#/pdc/providers/carpool/repositories/CarpoolStatusRepository.ts";
import { assertDistinctDatabases, shadowSourcePool } from "#/pdc/providers/shadow/source.ts";
import { assertRejects } from "#/lib/test/assert.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import type { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sinon from "sinon";
import { PgRequestSource, serviceTarget } from "./pgReplay.ts";
import { replay } from "./replay.ts";

function services(connection: PostgresConnection) {
  const requests = new CarpoolRequestRepository(connection);
  const service = new CarpoolAcquisitionService(
    connection,
    new CarpoolStatusRepository(connection),
    requests,
    new CarpoolLookupRepository(connection),
    new CarpoolRepository(connection),
    new CarpoolGeoRepository(connection),
    sinon.createStubInstance(GeoProvider),
  );
  return { service, requests };
}

async function snapshot(connection: PostgresConnection) {
  const { rows } = await connection.getClient().query(sql`
    SELECT c.operator_journey_id, c.distance,
      to_json(c.created_at) #>> '{}' AS created_at,
      s.acquisition_status,
      t.labels,
      array_agg(json_build_array(to_json(r.created_at) #>> '{}', r.api_version, r.cancel_code) ORDER BY r._id) AS requests
    FROM carpool_v2.carpools c
    JOIN carpool_v2.status s ON s.carpool_id = c._id
    JOIN carpool_v2.requests r ON r.carpool_id = c._id
    LEFT JOIN carpool_v2.terms_violation_error_labels t ON t.carpool_id = c._id
    WHERE c.operator_journey_id LIKE 'replay-%'
    GROUP BY 1, 2, 3, 4, 5
    ORDER BY 1
  `);
  return rows;
}

describe("shadow:replay, base source vers base shadow", () => {
  const prodDb = makeDbBeforeAfter();
  const shadowDb = makeDbBeforeAfter();
  let prod: DbContext;
  let shadow: DbContext;
  let pool: pg.Pool;
  // hors des lignes du seed, reçues maintenant
  const from = "2026-12-13T00:00:00.000Z";
  const to = "2026-12-14T00:00:00.000Z";

  const journey = (id: string, start: string, extra: object = {}) => ({
    ...insertableCarpool,
    operator_journey_id: id,
    operator_trip_id: id,
    driver_identity_key: `${id}-d`,
    passenger_identity_key: `${id}-p`,
    start_datetime: new Date(start),
    end_datetime: new Date(new Date(start).getTime() + 1_800_000),
    api_version: "3.2",
    ...extra,
  });

  beforeAll(async () => {
    [prod, shadow] = await Promise.all([prodDb.before(), shadowDb.before()]);
    const { service } = services(prod.connection);
    // prod : réception à l'heure, mise à jour, annulation, et un envoi tardif (expired)
    await service.registerRequest(journey("replay-a", "2026-12-13T07:00:00Z"), {
      created_at: "2026-12-13T07:40:00.123456+00:00",
    });
    await service.patchCarpool(
      { api_version: "3.2", operator_id: 1, operator_journey_id: "replay-a", distance: 4_200 },
      { created_at: "2026-12-13T08:00:00.000001+00:00" },
    );
    await service.registerRequest(journey("replay-b", "2026-12-13T09:00:00Z", { api_version: "3.5" }), {
      created_at: "2026-12-13T09:45:00+00:00",
    });
    await service.cancelRequest(
      { api_version: "3.5", operator_id: 1, operator_journey_id: "replay-b", cancel_code: "OP", cancel_message: "x" },
      { created_at: "2026-12-13T10:00:00+00:00" },
    );
    await service.registerRequest(journey("replay-c", "2026-12-11T09:00:00Z"), {
      created_at: "2026-12-13T11:00:00+00:00",
    });
    pool = shadowSourcePool({
      SHADOW_SOURCE_POSTGRES_URL: prod.db.currentConnectionString,
      APP_POSTGRES_INSECURE: "true",
    });
  });

  afterAll(async () => {
    await pool?.end();
    await Promise.all([prodDb.after(prod), shadowDb.after(shadow)]);
  });

  it("reproduit trajets, requêtes et statuts avec les dates de réception d'origine", async () => {
    const { service, requests } = services(shadow.connection);
    const counters = await replay(new PgRequestSource(pool), serviceTarget(service, requests), {
      from,
      to,
      batchSize: 2,
    });

    assert.deepStrictEqual(counters, {
      read: 5,
      created: 3,
      patched: 1,
      canceled: 1,
      terms_violation: 1,
      already_replayed: 0,
      duplicate: 0,
      rejected: {},
    });
    const expected = await snapshot(prod.connection);
    assert.deepStrictEqual(expected.length, 3);
    assert.deepStrictEqual(await snapshot(shadow.connection), expected);
  });

  it("relancé, ne réécrit rien (reprise)", async () => {
    const { service, requests } = services(shadow.connection);
    const counters = await replay(new PgRequestSource(pool), serviceTarget(service, requests), {
      from,
      to,
      batchSize: 500,
    });
    assert.deepStrictEqual([counters.read, counters.already_replayed, counters.created], [5, 5, 0]);
    assert.deepStrictEqual(await snapshot(shadow.connection), await snapshot(prod.connection));
  });

  it("refuse une cible qui est la base source", async () => {
    await assertDistinctDatabases(pool, shadow.connection.getClient());
    await assertRejects(() => assertDistinctDatabases(pool, prod.connection.getClient()), Error, "même base");
  });

  it("la session source est en lecture seule", async () => {
    await assert.rejects(pool.query("DELETE FROM carpool_v2.requests"), /read-only/);
  });
});
