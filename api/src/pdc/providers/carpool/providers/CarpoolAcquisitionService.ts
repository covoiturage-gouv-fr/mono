import { ConflictException, NotFoundException, provider } from "#/ilos/common/index.ts";
import { type PoolClient, PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import { env_or_false } from "#/lib/env/index.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import { addMinutes, differenceInHours, endOfDay, startOfDay } from "#/pdc/helpers/dates.helper.ts";
import { getTzFromLon } from "#/pdc/helpers/geo.helper.ts";
import {
  CarpoolAnomalyStatusEnum,
  CarpoolFraudStatusEnum,
  type Position,
} from "#/pdc/providers/carpool/interfaces/common.ts";
import { GeoProvider } from "#/pdc/providers/geo/index.ts";
import {
  type CancelRequest,
  CarpoolAcquisitionStatusEnum,
  MAX_TRIPS_PER_DAY,
  type PatchRequest,
  type ProcessGeoParams,
  type ProcessGeoResults,
  type RegisterRequest,
  type RegisterResponse,
  type TermsViolationErrorDetails,
} from "../interfaces/index.ts";
import { CarpoolGeoRepository } from "../repositories/CarpoolGeoRepository.ts";
import { CarpoolLookupRepository } from "../repositories/CarpoolLookupRepository.ts";
import { CarpoolRepository } from "../repositories/CarpoolRepository.ts";
import { CarpoolRequestRepository } from "../repositories/CarpoolRequestRepository.ts";
import { CarpoolStatusRepository } from "../repositories/CarpoolStatusRepository.ts";
import { CarpoolAcquisitionStatus } from "../status/index.ts";

const log = taggedLogger("[geo]");

// Rejeu shadow : date de réception d'origine, sinon now() de la base.
export type ReceivedAt = { created_at?: Date | string };

export class CarpoolAcquisitionService {
  static readonly ilos = provider();
  static readonly inject = [
    PostgresConnection,
    CarpoolStatusRepository,
    CarpoolRequestRepository,
    CarpoolLookupRepository,
    CarpoolRepository,
    CarpoolGeoRepository,
    GeoProvider,
  ] as const;

  protected connection: PostgresConnection;
  protected statusRepository: CarpoolStatusRepository;
  protected requestRepository: CarpoolRequestRepository;
  protected lookupRepository: CarpoolLookupRepository;
  protected carpoolRepository: CarpoolRepository;
  protected geoRepository: CarpoolGeoRepository;
  protected geoService: GeoProvider;
  constructor(
    connection: PostgresConnection,
    statusRepository: CarpoolStatusRepository,
    requestRepository: CarpoolRequestRepository,
    lookupRepository: CarpoolLookupRepository,
    carpoolRepository: CarpoolRepository,
    geoRepository: CarpoolGeoRepository,
    geoService: GeoProvider,
  ) {
    this.connection = connection;
    this.statusRepository = statusRepository;
    this.requestRepository = requestRepository;
    this.lookupRepository = lookupRepository;
    this.carpoolRepository = carpoolRepository;
    this.geoRepository = geoRepository;
    this.geoService = geoService;
  }

  public async verifyTermsViolation(data: {
    operator_id: number;
    created_at: Date;
    distance: number;
    driver_identity_key: string;
    passenger_identity_key: string;
    start_datetime: Date;
    end_datetime: Date;
    operator_trip_id: string;
    start_position: Position;
  }, client?: PoolClient): Promise<TermsViolationErrorDetails> {
    const result: TermsViolationErrorDetails = [];
    // The journey has been sent too late
    if (differenceInHours(data.created_at, data.start_datetime) > 24) {
      result.push({ label: "expired" });
    }

    if (data.distance < 1_000) {
      result.push({ label: "distance_too_short" });
    }

    // Count each user's trips separately (not the union of both), otherwise two
    // regular users each under the limit get flagged for their combined total.
    const tz = getTzFromLon(data.start_position.lon);
    const start_date = {
      min: startOfDay(data.start_datetime, tz),
      max: endOfDay(data.start_datetime, tz),
    };
    const driverJourneyCount = await this.lookupRepository.countJourneyBy({
      operator_id: data.operator_id,
      identity_key: [data.driver_identity_key],
      identity_key_or: true,
      start_date,
    }, client);
    const passengerJourneyCount = await this.lookupRepository.countJourneyBy({
      operator_id: data.operator_id,
      identity_key: [data.passenger_identity_key],
      identity_key_or: true,
      start_date,
    }, client);
    if (Math.max(driverJourneyCount, passengerJourneyCount) > MAX_TRIPS_PER_DAY) {
      result.push({
        label: "too_many_trips_by_day",
        metas: { driver: driverJourneyCount, passenger: passengerJourneyCount, limit: MAX_TRIPS_PER_DAY },
      });
    }

    // This select all distinct operator_trip_id that started before
    // 30 minutes after the end of the current trip OR ended after
    // 30 minutes before the start of the current trip
    const journeyCloseCount = await this.lookupRepository.countJourneyBy({
      operator_id: data.operator_id,
      identity_key: [data.driver_identity_key, data.passenger_identity_key],
      identity_key_or: false,
      start_date: { min: data.start_datetime, max: addMinutes(data.end_datetime, 30) },
      end_date: { min: addMinutes(data.start_datetime, -30), max: data.end_datetime },
      operator_trip_id: data.operator_trip_id,
    }, client);
    if (journeyCloseCount >= 1) {
      result.push({ label: "too_close_trips" });
    }

    return result;
  }

  public async registerRequest(data: RegisterRequest, { created_at }: ReceivedAt = {}): Promise<RegisterResponse> {
    const conn = await this.connection.getClient().connect();
    await conn.query("BEGIN");
    try {
      const { api_version, ...carpoolData } = data;
      const carpool = await this.carpoolRepository.register(carpoolData, conn, created_at);
      const request = await this.requestRepository.save(
        {
          api_version,
          carpool_id: carpool._id,
          operator_id: data.operator_id,
          operator_journey_id: data.operator_journey_id,
          payload: carpoolData,
          ...(created_at ? { created_at } : {}),
        },
        conn,
      );
      if (carpool.conflict) {
        throw new ConflictException(`Carpool already registered at ${carpool.created_at}`, {
          type: "journey-already-exists",
          detail: `Ce trajet est déjà enregistré (reçu le ${new Date(carpool.created_at).toISOString()}).`,
        });
      }
      let terms_violation_error_details: TermsViolationErrorDetails = [];
      if (env_or_false("APP_DISABLE_TERMS_VALIDATION")) {
        await this.statusRepository.saveAcquisitionStatus(
          new CarpoolAcquisitionStatus(
            carpool._id,
            request._id,
            CarpoolAcquisitionStatusEnum.Received,
          ),
          conn,
          created_at,
        );
      } else {
        terms_violation_error_details = await this.verifyTermsViolation({
          operator_id: data.operator_id,
          created_at: carpool.created_at,
          distance: data.distance,
          driver_identity_key: data.driver_identity_key,
          passenger_identity_key: data.passenger_identity_key,
          operator_trip_id: data.operator_trip_id,
          start_datetime: data.start_datetime,
          end_datetime: data.end_datetime,
          start_position: data.start_position,
        }, conn);

        await this.statusRepository.saveAcquisitionStatus(
          new CarpoolAcquisitionStatus(
            carpool._id,
            request._id,
            terms_violation_error_details.length
              ? CarpoolAcquisitionStatusEnum.TermsViolationError
              : CarpoolAcquisitionStatusEnum.Received,
          ),
          conn,
          created_at,
        );

        if (terms_violation_error_details.length) {
          await this.statusRepository.setTermsViolationErrorLabels(
            carpool._id,
            terms_violation_error_details.map((d) => d.label),
            conn,
          );
        }
      }

      await conn.query("COMMIT");
      return {
        terms_violation_error_labels: terms_violation_error_details.map((d) => d.label),
        terms_violation_error_details,
        created_at: carpool.created_at,
      };
    } catch (e) {
      await conn.query("ROLLBACK");
      throw e;
    } finally {
      conn.release();
    }
  }

  public async patchCarpool(data: PatchRequest, { created_at }: ReceivedAt = {}): Promise<void> {
    const conn = await this.connection.getClient().connect();
    await conn.query("BEGIN");
    try {
      const { api_version, operator_id, operator_journey_id, ...carpoolData } = data;

      // Sans ce contrôle, le PATCH repasse un trajet annulé en « updated » ; verrou contre un cancel simultané.
      const current = await this.lookupRepository.findOneStatus(operator_id, operator_journey_id, conn, true);
      if (current?.acquisition_status === CarpoolAcquisitionStatusEnum.Canceled) {
        throw new ConflictException("Journey is canceled and cannot be updated", {
          type: "journey-canceled",
          detail: "Ce trajet est annulé et ne peut plus être modifié.",
        });
      }

      const carpool = await this.carpoolRepository.update(
        operator_id,
        operator_journey_id,
        carpoolData,
        conn,
      );

      const request = await this.requestRepository.save(
        {
          api_version,
          operator_id,
          operator_journey_id,
          carpool_id: carpool._id,
          payload: carpoolData,
          ...(created_at ? { created_at } : {}),
        },
        conn,
      );

      await this.statusRepository.saveAcquisitionStatus(
        new CarpoolAcquisitionStatus(
          carpool._id,
          request._id,
          CarpoolAcquisitionStatusEnum.Updated,
        ),
        conn,
        created_at,
      );

      await this.statusRepository.saveFraudStatus(carpool._id, CarpoolFraudStatusEnum.Pending, conn);
      await this.statusRepository.saveAnomalyStatus(carpool._id, CarpoolAnomalyStatusEnum.Pending, conn);

      await this.geoRepository.delete(carpool._id, conn);

      await conn.query("COMMIT");
    } catch (e) {
      await conn.query("ROLLBACK");
      throw e;
    } finally {
      conn.release();
    }
  }

  public async cancelRequest(data: CancelRequest, { created_at }: ReceivedAt = {}): Promise<void> {
    const conn = await this.connection.getClient().connect();
    await conn.query("BEGIN");
    try {
      const carpool = await this.lookupRepository.findOneStatus(
        data.operator_id,
        data.operator_journey_id,
      );
      if (!carpool) {
        throw new NotFoundException();
      }
      const request = await this.requestRepository.save(
        {
          ...data,
          carpool_id: carpool._id,
          ...(created_at ? { created_at } : {}),
        },
        conn,
      );
      await this.statusRepository.saveAcquisitionStatus(
        new CarpoolAcquisitionStatus(
          carpool._id,
          request._id,
          CarpoolAcquisitionStatusEnum.Canceled,
        ),
        conn,
        created_at,
      );
      await conn.query("COMMIT");
    } catch (e) {
      await conn.query("ROLLBACK");
      throw e;
    } finally {
      conn.release();
    }
  }

  public async processGeo(params: ProcessGeoParams): Promise<ProcessGeoResults> {
    const conn = await this.connection.getClient().connect();
    try {
      const list = await this.geoRepository.findProcessable({
        limit: params.batchSize,
        from: params.from,
        to: params.to,
        failedOnly: params.failedOnly,
        after: params.after,
      }, conn);

      let failed = 0;
      for (const item of list) {
        await conn.query("BEGIN");
        try {
          const start = await this.geoService.positionToInsee(item.start);
          const end = await this.geoService.positionToInsee(item.end);

          await this.geoRepository.upsert({
            carpool_id: item.carpool_id,
            start_geo_code: start,
            end_geo_code: end,
          }, conn);

          await this.statusRepository.setGeoProcessingStatus(
            item.carpool_id,
            CarpoolAcquisitionStatusEnum.Processed,
            conn,
          );
          await conn.query("COMMIT");
        } catch (e) {
          failed++;
          await conn.query("ROLLBACK");
          await this.statusRepository.setGeoProcessingStatus(
            item.carpool_id,
            CarpoolAcquisitionStatusEnum.Failed,
            conn,
          );

          await this.geoRepository.upsert({
            carpool_id: item.carpool_id,
            error: (e as Error).message,
          }, conn);
          log.error("encode carpool geo", { carpool_id: item.carpool_id, error: errorCode(e) });
        }
      }

      const last = list.at(-1);
      const cursor = last && { start_datetime: last.start_datetime, _id: last.carpool_id };
      return { count: list.length, failed, cursor };
    } finally {
      conn.release();
    }
  }
}
