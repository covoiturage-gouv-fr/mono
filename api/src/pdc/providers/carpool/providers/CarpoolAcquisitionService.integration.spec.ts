import assert from "node:assert/strict";
import { after as afterAll, afterEach, before as beforeAll, beforeEach, describe, it } from "node:test";
import { assertObjectMatch, assertRejects } from "#/lib/test/assert.ts";
import { ConflictException } from "#/ilos/common/index.ts";
import sql, { raw } from "#/lib/pg/sql.ts";
import { GeoProvider } from "#/pdc/providers/geo/index.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import sinon, { type SinonSandbox, type SinonSpiedInstance } from "sinon";
import { insertableCarpool, updatableCarpool } from "../mocks/database/carpool.ts";
import { CarpoolGeoRepository } from "../repositories/CarpoolGeoRepository.ts";
import { CarpoolLookupRepository } from "../repositories/CarpoolLookupRepository.ts";
import { CarpoolRepository } from "../repositories/CarpoolRepository.ts";
import { CarpoolRequestRepository } from "../repositories/CarpoolRequestRepository.ts";
import { CarpoolStatusRepository } from "../repositories/CarpoolStatusRepository.ts";
import { CarpoolAcquisitionService } from "./CarpoolAcquisitionService.ts";

describe("CarpoolAcquisitionService", () => {
  let carpoolRepository: CarpoolRepository;
  let statusRepository: CarpoolStatusRepository;
  let requestRepository: CarpoolRequestRepository;
  let lookupRepository: CarpoolLookupRepository;
  let geoRepository: CarpoolGeoRepository;
  let geoService: GeoProvider;
  let db: DbContext;
  let sinonSB: SinonSandbox;

  const { before, after } = makeDbBeforeAfter();
  beforeAll(async () => {
    db = await before();
    geoService = sinon.createStubInstance(GeoProvider);
    carpoolRepository = new CarpoolRepository(db.connection);
    statusRepository = new CarpoolStatusRepository(db.connection);
    requestRepository = new CarpoolRequestRepository(db.connection);
    lookupRepository = new CarpoolLookupRepository(db.connection);
    geoRepository = new CarpoolGeoRepository(db.connection);
  });

  afterAll(async () => {
    await after(db);
  });

  beforeEach(() => {
    sinonSB = sinon.createSandbox();
  });

  afterEach(() => {
    sinonSB.restore();
  });

  type Spied<T> = T | SinonSpiedInstance<T>;
  type Overrides = Partial<{
    statusRepository: Spied<CarpoolStatusRepository>;
    requestRepository: Spied<CarpoolRequestRepository>;
    lookupRepository: Spied<CarpoolLookupRepository>;
    carpoolRepository: Spied<CarpoolRepository>;
    geoRepository: Spied<CarpoolGeoRepository>;
    geoService: Spied<GeoProvider>;
  }>;

  // sinon.spy(obj) instrumente l'objet en place : le cast est sûr
  function getService(o: Overrides = {}): CarpoolAcquisitionService {
    return new CarpoolAcquisitionService(
      db.connection,
      (o.statusRepository ?? statusRepository) as CarpoolStatusRepository,
      (o.requestRepository ?? requestRepository) as CarpoolRequestRepository,
      (o.lookupRepository ?? lookupRepository) as CarpoolLookupRepository,
      (o.carpoolRepository ?? carpoolRepository) as CarpoolRepository,
      (o.geoRepository ?? geoRepository) as CarpoolGeoRepository,
      (o.geoService ?? geoService) as GeoProvider,
    );
  }

  it("Should create carpool", async () => {
    const carpoolRepositoryL = sinonSB.spy(carpoolRepository);
    const requestRepositoryL = sinonSB.spy(requestRepository);
    const statusRepositoryL = sinonSB.spy(statusRepository);

    const service = getService({
      carpoolRepository: carpoolRepositoryL,
      requestRepository: requestRepositoryL,
      statusRepository: statusRepositoryL,
    });

    const data = { ...insertableCarpool };
    await service.registerRequest({ ...data, api_version: "3" });

    assert(carpoolRepositoryL.register.calledOnce);
    assert(requestRepositoryL.save.calledOnce);
    assert(statusRepositoryL.saveAcquisitionStatus.calledOnce);

    const r = await lookupRepository.findOne(
      data.operator_id,
      data.operator_journey_id,
    );

    const { _id, uuid: _uuid, created_at: _created_at, updated_at: _updated_at, ...carpool } = r || {};

    assertObjectMatch(carpool, {
      ...data,
      fraud_status: "pending",
      acquisition_status: "received",
    });
  });

  it("Should throw conflict exception on existing carpool", async () => {
    // Arrange
    const carpoolRepositoryL = sinonSB.spy(carpoolRepository);
    const requestRepositoryL = sinonSB.spy(requestRepository);
    const statusRepositoryL = sinonSB.spy(statusRepository);

    const service = getService({
      carpoolRepository: carpoolRepositoryL,
      requestRepository: requestRepositoryL,
      statusRepository: statusRepositoryL,
    });

    const data = { ...insertableCarpool };

    // Act & Assert
    const duplicate = await assertRejects(
      () => service.registerRequest({ ...data, api_version: "3" }),
      ConflictException,
    );
    assert.deepStrictEqual(duplicate.problem?.type, "journey-already-exists");

    // Assert
    assert(carpoolRepositoryL.register.calledOnce);
    assert(requestRepositoryL.save.calledOnce);
    assert(statusRepositoryL.saveAcquisitionStatus.notCalled);

    const r = await lookupRepository.findOne(
      data.operator_id,
      data.operator_journey_id,
    );

    const { _id, uuid: _uuid, created_at: _created_at, updated_at: _updated_at, ...carpool } = r || {};

    assertObjectMatch(carpool, {
      ...data,
      fraud_status: "pending",
      acquisition_status: "received",
    });
  });

  it("Should patch carpool", async () => {
    const carpoolRepositoryL = sinonSB.spy(carpoolRepository);
    const requestRepositoryL = sinonSB.spy(requestRepository);
    const statusRepositoryL = sinonSB.spy(statusRepository);

    const service = getService({
      carpoolRepository: carpoolRepositoryL,
      requestRepository: requestRepositoryL,
      statusRepository: statusRepositoryL,
    });

    const data = { ...updatableCarpool };
    await service.patchCarpool({
      ...data,
      api_version: "3",
      operator_id: insertableCarpool.operator_id,
      operator_journey_id: insertableCarpool.operator_journey_id,
    });

    assert(carpoolRepositoryL.update.calledOnce);
    assert(requestRepositoryL.save.calledOnce);
    assert(statusRepositoryL.saveAcquisitionStatus.calledOnce);

    const r = await lookupRepository.findOne(
      insertableCarpool.operator_id,
      insertableCarpool.operator_journey_id,
    );

    const { _id, uuid: _uuid, created_at: _created_at, updated_at: _updated_at, ...carpool } = r || {};

    assertObjectMatch(carpool, {
      ...insertableCarpool,
      ...updatableCarpool,
      fraud_status: "pending",
      acquisition_status: "updated",
    });
  });

  it("Should cancel carpool", async () => {
    const lookupRepositoryL = sinonSB.spy(lookupRepository);
    const requestRepositoryL = sinonSB.spy(requestRepository);
    const statusRepositoryL = sinonSB.spy(statusRepository);

    const service = getService({
      lookupRepository: lookupRepositoryL,
      requestRepository: requestRepositoryL,
      statusRepository: statusRepositoryL,
    });

    const data = {
      cancel_code: "FRAUD",
      cancel_message: "Got u",
      api_version: "3",
      operator_id: insertableCarpool.operator_id,
      operator_journey_id: insertableCarpool.operator_journey_id,
    };
    await service.cancelRequest(data);

    assert(lookupRepositoryL.findOneStatus.calledOnce);
    assert(requestRepositoryL.save.calledOnce);
    assert(statusRepositoryL.saveAcquisitionStatus.calledOnce);

    const r = lookupRepository.findOne(
      insertableCarpool.operator_id,
      insertableCarpool.operator_journey_id,
    );

    const { _id, uuid: _uuid, created_at: _created_at, updated_at: _updated_at, ...carpool } = await r || {};

    assertObjectMatch(carpool, {
      ...insertableCarpool,
      ...updatableCarpool,
      fraud_status: "pending",
      acquisition_status: "canceled",
    });
  });

  it("Should refuse to patch a canceled carpool, whatever the API version", async () => {
    const service = getService({});
    const canceled = await assertRejects(
      () =>
        service.patchCarpool({
          ...updatableCarpool,
          api_version: "3.4",
          operator_id: insertableCarpool.operator_id,
          operator_journey_id: insertableCarpool.operator_journey_id,
        }),
      ConflictException,
    );
    assert.deepStrictEqual(canceled.problem?.type, "journey-canceled");
    const r = await lookupRepository.findOne(insertableCarpool.operator_id, insertableCarpool.operator_journey_id);
    assert.deepStrictEqual(r?.acquisition_status, "canceled");
  });

  it("Should rollback if something fails", async () => {
    const carpoolRepositoryL = sinonSB.spy(carpoolRepository);
    const requestRepositoryL = sinonSB.spy(requestRepository);
    sinonSB.replace(
      statusRepository,
      "saveAcquisitionStatus",
      sinonSB.fake.throws(new Error("DB")),
    );

    const service = getService({
      carpoolRepository: carpoolRepositoryL,
      requestRepository: requestRepositoryL,
    });

    const data = {
      ...insertableCarpool,
      operator_journey_id: "operator_journey_id_2",
    };
    await assertRejects(async () => await service.registerRequest({ ...data, api_version: "3" }));

    assert(carpoolRepositoryL.register.calledOnce);
    assert(requestRepositoryL.save.calledOnce);

    const result = await db.connection
      .getClient()
      .query(
        sql`SELECT * FROM ${
          raw(carpoolRepository.table)
        } WHERE operator_id = ${data.operator_id} AND operator_journey_id = ${data.operator_journey_id}`,
      );
    assert.deepStrictEqual(result.rows, []);
  });

  it("Should raise error if distance too short terms is violated", async () => {
    const carpoolL = sinonSB.spy(lookupRepository);
    const service = getService({
      lookupRepository: carpoolL,
    });

    const data = {
      operator_id: 1,
      created_at: new Date("2024-01-01T05:00:00.000Z"),
      distance: 4_000,
      driver_identity_key: "key_driver",
      passenger_identity_key: "key_passenger",
      start_datetime: new Date("2024-01-01T02:00:00.000Z"),
      end_datetime: new Date("2024-01-01T04:00:00.000Z"),
      operator_trip_id: "operator_trip_id",
      start_position: { lon: 2.3522, lat: 48.8566 },
    };

    const errors = await service.verifyTermsViolation({ ...data, distance: 100 });
    assert.deepStrictEqual(errors, [{ label: "distance_too_short" }]);
    assert.deepStrictEqual(
      carpoolL.countJourneyBy.getCalls().map((c) => c.args),
      [
        [
          {
            identity_key: ["key_driver"],
            identity_key_or: true,
            start_date: {
              max: new Date("2024-01-01T22:59:59.999Z"),
              min: new Date("2023-12-31T23:00:00.000Z"),
            },
            operator_id: 1,
          },
          undefined,
        ],
        [
          {
            identity_key: ["key_passenger"],
            identity_key_or: true,
            start_date: {
              max: new Date("2024-01-01T22:59:59.999Z"),
              min: new Date("2023-12-31T23:00:00.000Z"),
            },
            operator_id: 1,
          },
          undefined,
        ],
        [
          {
            identity_key: ["key_driver", "key_passenger"],
            identity_key_or: false,
            start_date: {
              min: new Date("2024-01-01T02:00:00.000Z"),
              max: new Date("2024-01-01T04:30:00.000Z"),
            },
            end_date: {
              min: new Date("2024-01-01T01:30:00.000Z"),
              max: new Date("2024-01-01T04:00:00.000Z"),
            },
            operator_trip_id: "operator_trip_id",
            operator_id: 1,
          },
          undefined,
        ],
      ],
    );
  });

  it("Should raise error if expired terms is violated", async () => {
    const carpoolL = sinonSB.spy(lookupRepository);
    const service = getService({
      lookupRepository: carpoolL,
    });

    const data = {
      operator_id: 1,
      created_at: new Date("2024-10-24 06:37:58.000Z"),
      start_datetime: new Date("2024-10-23 05:00:00.000Z"),
      distance: 4_000,
      driver_identity_key: "key_driver",
      passenger_identity_key: "key_passenger",
      end_datetime: new Date("2024-10-23 07:20:00.000Z"),
      operator_trip_id: "operator_trip_id",
      start_position: { lon: 2.3522, lat: 48.8566 },
    };

    const errors = await service.verifyTermsViolation(data);
    assert.deepStrictEqual(errors, [{ label: "expired" }]);
    assert.deepStrictEqual(
      carpoolL.countJourneyBy.getCalls().map((c) => c.args),
      [
        [
          {
            identity_key: ["key_driver"],
            identity_key_or: true,
            operator_id: 1,
            start_date: {
              max: new Date("2024-10-23T21:59:59.999Z"),
              min: new Date("2024-10-22T22:00:00.000Z"),
            },
          },
          undefined,
        ],
        [
          {
            identity_key: ["key_passenger"],
            identity_key_or: true,
            operator_id: 1,
            start_date: {
              max: new Date("2024-10-23T21:59:59.999Z"),
              min: new Date("2024-10-22T22:00:00.000Z"),
            },
          },
          undefined,
        ],
        [
          {
            end_date: {
              max: new Date("2024-10-23T07:20:00.000Z"),
              min: new Date("2024-10-23T04:30:00.000Z"),
            },
            identity_key: [
              "key_driver",
              "key_passenger",
            ],
            identity_key_or: false,
            operator_id: 1,
            operator_trip_id: "operator_trip_id",
            start_date: {
              max: new Date("2024-10-23T07:50:00.000Z"),
              min: new Date("2024-10-23T05:00:00.000Z"),
            },
          },
          undefined,
        ],
      ],
    );
  });

  describe("too_many_trips_by_day", () => {
    const operator_id = insertableCarpool.operator_id;
    // created_at is set by the DB to "now" on insert, so start_datetime must stay
    // recent (< 24h) to avoid tripping the unrelated "expired" rule.
    // Trips are counted per Paris day: keep the 150 min window on a single one.
    const parisDay = (d: Date) => d.toLocaleDateString("sv-SE", { timeZone: "Europe/Paris" });
    const day = [4, 23].map((h) => new Date(Date.now() - h * 3_600_000))
      .find((d) => parisDay(d) === parisDay(new Date(d.valueOf() + 150 * 60_000)))!;

    function tripAt(minuteOffset: number, overrides: Partial<typeof insertableCarpool>) {
      const start_datetime = new Date(day.valueOf() + minuteOffset * 60_000);
      return {
        ...insertableCarpool,
        operator_id,
        start_datetime,
        end_datetime: new Date(start_datetime.valueOf() + 1_800_000),
        ...overrides,
      };
    }

    async function register(service: CarpoolAcquisitionService, data: ReturnType<typeof tripAt>) {
      return service.registerRequest({ ...data, api_version: "3" });
    }

    it("Should not flag two regular users each having 4 trips a day meeting for a 5th trip together", async () => {
      const service = getService({});
      const driver_identity_key = "a".repeat(64);
      const passenger_identity_key = "b".repeat(64);

      // driver already did 4 trips today, each with a different passenger
      for (let i = 0; i < 4; i++) {
        await register(
          service,
          tripAt(i * 15, {
            operator_journey_id: `too_many_driver_${i}`,
            operator_trip_id: `too_many_driver_${i}`,
            driver_identity_key,
            passenger_identity_key: `driver_partner_${i}`.padEnd(64, "0"),
          }),
        );
      }

      // passenger already did 4 trips today, each with a different driver
      for (let i = 0; i < 4; i++) {
        await register(
          service,
          tripAt(60 + i * 15, {
            operator_journey_id: `too_many_passenger_${i}`,
            operator_trip_id: `too_many_passenger_${i}`,
            driver_identity_key: `passenger_partner_${i}`.padEnd(64, "0"),
            passenger_identity_key,
          }),
        );
      }

      // driver and passenger meet for a 5th trip each, together
      const res = await register(
        service,
        tripAt(150, {
          operator_journey_id: "too_many_together",
          operator_trip_id: "too_many_together",
          driver_identity_key,
          passenger_identity_key,
        }),
      );

      assert(!res.terms_violation_error_labels.includes("too_many_trips_by_day"));
    });

    it("Should flag a user having 5 trips a day", async () => {
      const service = getService({});
      const driver_identity_key = "c".repeat(64);

      for (let i = 0; i < 5; i++) {
        await register(
          service,
          tripAt(i * 15, {
            operator_journey_id: `five_trips_${i}`,
            operator_trip_id: `five_trips_${i}`,
            driver_identity_key,
            passenger_identity_key: `five_trips_partner_${i}`.padEnd(64, "0"),
          }),
        );
      }

      const res = await register(
        service,
        tripAt(150, {
          operator_journey_id: "five_trips_new",
          operator_trip_id: "five_trips_new",
          driver_identity_key,
          passenger_identity_key: "new_partner".padEnd(64, "0"),
        }),
      );

      assert(res.terms_violation_error_labels.includes("too_many_trips_by_day"));

      const detail = res.terms_violation_error_details.find((d) => d.label === "too_many_trips_by_day");
      assert(detail && "metas" in detail);
      assert.deepStrictEqual(detail.metas, { driver: 5, passenger: 0, limit: 4 });
    });
  });

  it("Should keep terms_violation_error status when geo batch processes the carpool", async () => {
    const service = getService({});

    const data = {
      ...insertableCarpool,
      operator_journey_id: "tve_geo_guard",
      distance: 100, // triggers distance_too_short
    };

    const res = await service.registerRequest({ ...data, api_version: "3" });
    assert(res.terms_violation_error_labels.includes("distance_too_short"));

    const before = await statusRepository.getStatusByOperatorJourneyId(
      data.operator_id,
      data.operator_journey_id,
    );
    assert.deepStrictEqual(before?.acquisition_status, "terms_violation_error");

    // The geo batch must geocode the carpool WITHOUT downgrading its status.
    await service.processGeo({
      batchSize: 1000,
      from: new Date(Date.now() - 86_400_000),
      to: new Date(Date.now() + 86_400_000),
      failedOnly: false,
    });

    const after = await statusRepository.getStatusByOperatorJourneyId(
      data.operator_id,
      data.operator_journey_id,
    );
    assert.deepStrictEqual(after?.acquisition_status, "terms_violation_error");
  });

  it("Should move a received carpool to processed when geo batch runs", async () => {
    const service = getService({});

    const data = {
      ...insertableCarpool,
      operator_journey_id: "geo_no_violation",
      driver_identity_key: "2".repeat(64),
      passenger_identity_key: "3".repeat(64),
    };

    const res = await service.registerRequest({ ...data, api_version: "3" });
    assert.deepStrictEqual(res.terms_violation_error_labels, []);

    const before = await statusRepository.getStatusByOperatorJourneyId(
      data.operator_id,
      data.operator_journey_id,
    );
    assert.deepStrictEqual(before?.acquisition_status, "received");

    await service.processGeo({
      batchSize: 1000,
      from: new Date(Date.now() - 86_400_000),
      to: new Date(Date.now() + 86_400_000),
      failedOnly: false,
    });

    const after = await statusRepository.getStatusByOperatorJourneyId(
      data.operator_id,
      data.operator_journey_id,
    );
    assert.deepStrictEqual(after?.acquisition_status, "processed");
  });

  it("Should not process the same permanently failing carpools again when given the cursor", async () => {
    const failingGeo = sinon.createStubInstance(GeoProvider);
    failingGeo.positionToInsee.rejects(new Error("geo down"));
    const service = getService({ geoService: failingGeo });

    const start_datetime = new Date("2023-04-01T08:00:00.000Z");
    const conn = await db.connection.getClient().connect();
    for (let i = 0; i < 3; i++) {
      await carpoolRepository.register({
        ...insertableCarpool,
        operator_journey_id: `geo_failed_loop_${i}`,
        start_datetime,
        end_datetime: new Date("2023-04-01T09:00:00.000Z"),
      }, conn);
    }
    conn.release();
    const params = {
      batchSize: 1,
      from: new Date("2023-04-01T00:00:00.000Z"),
      to: new Date("2023-04-02T00:00:00.000Z"),
      failedOnly: true,
    };

    const first = await service.processGeo(params);
    const second = await service.processGeo({ ...params, after: first.cursor });
    const third = await service.processGeo({ ...params, after: second.cursor });
    const last = await service.processGeo({ ...params, after: third.cursor });

    assert.deepStrictEqual([first.failed, second.failed, third.failed], [1, 1, 1]);
    assert.deepStrictEqual(new Set([first.cursor?._id, second.cursor?._id, third.cursor?._id]).size, 3);
    assert.deepStrictEqual(third.cursor?.start_datetime, start_datetime);
    assert.deepStrictEqual(last.count, 0);
  });

  describe("created_at imposé (rejeu shadow)", () => {
    const start = new Date("2026-12-13T07:00:00.000Z");
    const receivedAt = "2026-12-13T09:15:42.123456+00:00";
    const operator_journey_id = "shadow-replay-1";

    async function times() {
      const { rows } = await db.connection.getClient().query<
        { carpool: string; status: string; requests: string[] }
      >(sql`
        SELECT
          to_json(c.created_at) #>> '{}' AS carpool,
          to_json(s.updated_at) #>> '{}' AS status,
          array_agg(to_json(r.created_at) #>> '{}' ORDER BY r._id) AS requests
        FROM carpool_v2.carpools c
        JOIN carpool_v2.status s ON s.carpool_id = c._id
        JOIN carpool_v2.requests r ON r.carpool_id = c._id
        WHERE c.operator_id = 1 AND c.operator_journey_id = ${operator_journey_id}
        GROUP BY c.created_at, s.updated_at
      `);
      return rows[0];
    }

    it("garde la date de réception d'origine pour le trajet, la requête et le statut", async () => {
      const result = await getService().registerRequest({
        ...insertableCarpool,
        operator_journey_id,
        operator_trip_id: operator_journey_id,
        driver_identity_key: "shadow-driver",
        passenger_identity_key: "shadow-passenger",
        start_datetime: start,
        end_datetime: new Date(start.getTime() + 1_800_000),
        api_version: "3.2",
      }, { created_at: receivedAt });

      // 2h15 après le départ : pas « expired », alors que le départ est loin dans le passé
      assert.deepStrictEqual(result.terms_violation_error_labels, []);
      assert.deepStrictEqual(await times(), {
        carpool: "2026-12-13T09:15:42.123456+00:00",
        status: "2026-12-13T09:15:42.123456+00:00",
        requests: ["2026-12-13T09:15:42.123456+00:00"],
      });
    });

    it("garde la date d'origine des requêtes de mise à jour et d'annulation", async () => {
      const statusL = sinonSB.spy(statusRepository);
      const service = getService({ statusRepository: statusL });
      await service.patchCarpool(
        { api_version: "3.2", operator_id: 1, operator_journey_id, distance: 5_000 },
        { created_at: "2026-12-14T08:00:00.5+00:00" },
      );
      await service.cancelRequest(
        { api_version: "3.2", operator_id: 1, operator_journey_id, cancel_code: "X" },
        { created_at: "2026-12-15T08:00:00.000001+00:00" },
      );
      assert.deepStrictEqual((await times())?.requests, [
        "2026-12-13T09:15:42.123456+00:00",
        "2026-12-14T08:00:00.5+00:00",
        "2026-12-15T08:00:00.000001+00:00",
      ]);
      assert.deepStrictEqual(statusL.saveAcquisitionStatus.getCalls().map((c) => c.args[2]), [
        "2026-12-14T08:00:00.5+00:00",
        "2026-12-15T08:00:00.000001+00:00",
      ]);
    });

    it("le rejeu d'un trajet déjà présent répond 409", async () => {
      await assertRejects(
        () =>
          getService().registerRequest(
            { ...insertableCarpool, operator_journey_id, api_version: "3.2" },
            { created_at: receivedAt },
          ),
        ConflictException,
      );
    });
  });
});
