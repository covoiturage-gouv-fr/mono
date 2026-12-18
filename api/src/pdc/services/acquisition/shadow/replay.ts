import {
  ConflictException,
  InvalidParamsException,
  InvalidRequestException,
  NotFoundException,
  UnprocessableRequestException,
} from "#/ilos/common/index.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import type { CancelRequest, PatchRequest, RegisterRequest } from "#/pdc/providers/carpool/interfaces/index.ts";

const log = taggedLogger("[shadow]");

/** Ligne de carpool_v2.requests de la base source ; created_at en texte pour garder les microsecondes. */
export type SourceRequest = {
  _id: number;
  operator_id: number;
  operator_journey_id: string;
  api_version: string;
  created_at: string;
  payload: Record<string, unknown> | null;
  cancel_code: string | null;
  cancel_message: string | null;
};

export type Cursor = Pick<SourceRequest, "created_at" | "_id">;

export interface RequestSource {
  fetch(params: { from: string; to?: string; after?: Cursor; limit: number }): Promise<SourceRequest[]>;
}

export interface ReplayTarget {
  alreadyReplayed(row: SourceRequest): Promise<boolean>;
  /** Renvoie les libellés de violation des CGU. */
  create(request: RegisterRequest, created_at: string): Promise<string[]>;
  patch(request: PatchRequest, created_at: string): Promise<void>;
  cancel(request: CancelRequest, created_at: string): Promise<void>;
}

export type ReplayOptions = { from: string; to?: string; batchSize: number; dryRun?: boolean; rate?: number };

export type ReplayCounters = {
  read: number;
  created: number;
  patched: number;
  canceled: number;
  terms_violation: number;
  already_replayed: number;
  duplicate: number;
  rejected: Record<string, number>;
};

type Kind = "create" | "patch" | "cancel";

// Le payload d'une création porte operator_journey_id, celui d'une mise à jour seulement les champs modifiés.
export function classify(row: SourceRequest): Kind {
  if (row.payload === null) return "cancel";
  return "operator_journey_id" in row.payload ? "create" : "patch";
}

const DATE_FIELDS = ["start_datetime", "end_datetime"];

function revive(payload: Record<string, unknown>): Record<string, unknown> {
  const out = { ...payload };
  for (const key of DATE_FIELDS) {
    if (typeof out[key] === "string") out[key] = new Date(out[key] as string);
  }
  return out;
}

function identity(row: SourceRequest) {
  return { operator_id: row.operator_id, operator_journey_id: row.operator_journey_id, api_version: row.api_version };
}

export function toRegister(row: SourceRequest): RegisterRequest {
  return { ...revive(row.payload ?? {}), ...identity(row) } as unknown as RegisterRequest;
}

export function toPatch(row: SourceRequest): PatchRequest {
  return { ...identity(row), ...revive(row.payload ?? {}) } as unknown as PatchRequest;
}

export function toCancel(row: SourceRequest): CancelRequest {
  return {
    ...identity(row),
    ...(row.cancel_code !== null ? { cancel_code: row.cancel_code } : {}),
    ...(row.cancel_message !== null ? { cancel_message: row.cancel_message } : {}),
  };
}

const REJECTIONS = [
  ConflictException,
  NotFoundException,
  InvalidParamsException,
  InvalidRequestException,
  UnprocessableRequestException,
];
const isRejection = (e: unknown) => REJECTIONS.some((c) => e instanceof c);

export class Pacer {
  #next: number | undefined;
  readonly #interval: number;
  readonly #now: () => number;
  readonly #sleep: (ms: number) => Promise<void>;

  constructor(
    rate: number | undefined,
    now: () => number = Date.now,
    sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)),
  ) {
    this.#interval = rate && rate > 0 ? 1000 / rate : 0;
    this.#now = now;
    this.#sleep = sleep;
  }

  async wait(): Promise<void> {
    if (!this.#interval) return;
    const now = this.#now();
    if (this.#next !== undefined && this.#next > now) await this.#sleep(this.#next - now);
    this.#next = Math.max(now, this.#next ?? now) + this.#interval;
  }
}

async function apply(row: SourceRequest, kind: Kind, target: ReplayTarget, counters: ReplayCounters): Promise<void> {
  switch (kind) {
    case "create": {
      const labels = await target.create(toRegister(row), row.created_at);
      counters.created++;
      if (labels.length) counters.terms_violation++;
      return;
    }
    case "patch":
      await target.patch(toPatch(row), row.created_at);
      counters.patched++;
      return;
    case "cancel":
      await target.cancel(toCancel(row), row.created_at);
      counters.canceled++;
  }
}

/** Rejoue les requêtes de la source dans l'ordre (created_at, _id) ; idempotent. */
export async function replay(
  source: RequestSource,
  target: ReplayTarget,
  options: ReplayOptions,
  pacer = new Pacer(options.rate),
): Promise<ReplayCounters> {
  const counters: ReplayCounters = {
    read: 0,
    created: 0,
    patched: 0,
    canceled: 0,
    terms_violation: 0,
    already_replayed: 0,
    duplicate: 0,
    rejected: {},
  };
  let after: Cursor | undefined;
  do {
    const rows = await source.fetch({ from: options.from, to: options.to, after, limit: options.batchSize });
    for (const row of rows) {
      counters.read++;
      const kind = classify(row);
      if (await target.alreadyReplayed(row)) {
        counters.already_replayed++;
        continue;
      }
      if (options.dryRun) {
        counters[kind === "create" ? "created" : kind === "patch" ? "patched" : "canceled"]++;
        continue;
      }
      await pacer.wait();
      try {
        await apply(row, kind, target, counters);
      } catch (e) {
        if (!isRejection(e)) throw e;
        if (kind === "create" && e instanceof ConflictException) {
          counters.duplicate++;
        } else {
          const key = `${kind}:${errorCode(e).split(":")[0]}`;
          counters.rejected[key] = (counters.rejected[key] ?? 0) + 1;
        }
      }
    }
    const last = rows.at(-1);
    after = last && { created_at: last.created_at, _id: last._id };
    if (last) log.info("batch", { ...flatten(counters), cursor: last.created_at });
    if (rows.length < options.batchSize) break;
  } while (after);
  return counters;
}

export function flatten(counters: ReplayCounters): Record<string, number> {
  const { rejected, ...rest } = counters;
  return { ...rest, ...Object.fromEntries(Object.entries(rejected).map(([k, v]) => [`rejected_${k}`, v])) };
}
