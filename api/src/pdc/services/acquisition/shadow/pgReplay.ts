import type pg from "pg";
import sql, { empty } from "#/lib/pg/sql.ts";
import type { CarpoolAcquisitionService } from "#/pdc/providers/carpool/index.ts";
import type { CarpoolRequestRepository } from "#/pdc/providers/carpool/repositories/CarpoolRequestRepository.ts";
import type { ReplayTarget, RequestSource, SourceRequest } from "./replay.ts";

export class PgRequestSource implements RequestSource {
  readonly #pool: pg.Pool;

  constructor(pool: pg.Pool) {
    this.#pool = pool;
  }

  async fetch(
    { from, to, after, limit }: Parameters<RequestSource["fetch"]>[0],
  ): Promise<SourceRequest[]> {
    const { rows } = await this.#pool.query<SourceRequest>(sql`
      SELECT
        _id, operator_id, operator_journey_id, api_version,
        to_json(created_at) #>> '{}' AS created_at,
        payload, cancel_code, cancel_message
      FROM carpool_v2.requests
      WHERE created_at >= ${from}::timestamptz
        ${to ? sql`AND created_at < ${to}::timestamptz` : empty}
        ${after ? sql`AND (created_at, _id) > (${after.created_at}::timestamptz, ${after._id})` : empty}
      ORDER BY created_at, _id
      LIMIT ${limit}
    `);
    return rows;
  }
}

export function serviceTarget(service: CarpoolAcquisitionService, requests: CarpoolRequestRepository): ReplayTarget {
  return {
    alreadyReplayed: (row) => requests.exists(row),
    create: async (request, created_at) =>
      (await service.registerRequest(request, { created_at })).terms_violation_error_labels,
    patch: (request, created_at) => service.patchCarpool(request, { created_at }),
    cancel: (request, created_at) => service.cancelRequest(request, { created_at }),
  };
}
