import {
  MetadataLifetime,
  type StatefulContextInterface,
  type StatelessContextInterface,
} from "../../interfaces/index.ts";
import { MisconfigurationException } from "../exceptions/MisconfigurationException.ts";

export const LimitTargetEnum = {
  Driver: 0,
  Passenger: 1,
} as const;
export type LimitTargetEnum = (typeof LimitTargetEnum)[keyof typeof LimitTargetEnum];

export const LimitCounterTypeEnum = {
  Seats: 0,
  Trip: 1,
  DistinctTrip: 2,
  Amount: 3,
  Other: 4,
} as const;
export type LimitCounterTypeEnum = (typeof LimitCounterTypeEnum)[keyof typeof LimitCounterTypeEnum];

export type ConfiguredLimitInterface = [
  string,
  number,
  LimitStatelessStageHelper,
  LimitTargetEnum?,
];

interface LimitStatelessStageHelper {
  counter: LimitCounterTypeEnum;
  priority: number;
  (
    ctx: StatelessContextInterface,
    uuid: string,
    target?: LimitTargetEnum,
  ): void;
}

function getTargetUuid(
  target: LimitTargetEnum,
  ctx: StatelessContextInterface,
): string {
  const uuid = target === LimitTargetEnum.Driver ? ctx.carpool.driver_identity_key : ctx.carpool.passenger_identity_key;

  if (uuid === null || typeof uuid === "undefined") {
    const targetName = target === LimitTargetEnum.Driver ? "driver_identity_key" : "passenger_identity_key";
    throw new Error(`[getTargetUuid] Missing ${targetName} to build the limit key.`);
  }

  return `${target.toString()}-${uuid}`;
}

const TRIP_COUNTED = 1;
const TRIP_REFUSED = 2;

function tripMarkerUuid(uuid: string): string {
  return `${uuid}:trip`;
}

export function applyLimitsOnStatelessStage(
  limits: Array<ConfiguredLimitInterface>,
  ctx: StatelessContextInterface,
): void {
  for (const [uuid, , fn, target] of limits) {
    fn(ctx, uuid, target);
  }
}

export function applyLimitsOnStatefulStage(
  limits: Array<ConfiguredLimitInterface>,
  ctx: StatefulContextInterface,
): void {
  const sortedLimits = [...limits];
  sortedLimits.sort((
    [_a, _aa, fna],
    [_b, _bb, fnb],
  ) => (fnb.priority > fna.priority ? -1 : 1));

  for (const [uuid, max, fn] of sortedLimits) {
    applyLimitOnStatefulStage(ctx, uuid, max, fn);
  }
}

export const watchPersonTripCount: LimitStatelessStageHelper = (() => {
  function fn(ctx: StatelessContextInterface, uuid: string, target?: LimitTargetEnum): void {
    ctx.meta.register({
      uuid,
      name: "person_trip_counter",
      scope: getTargetUuid(target!, ctx),
      lifetime: MetadataLifetime.Always,
    });
  }
  fn.counter = LimitCounterTypeEnum.Trip;
  fn.priority = 100;
  return fn;
})();

export const watchForGlobalMaxAmount: LimitStatelessStageHelper = (() => {
  function fn(ctx: StatelessContextInterface, uuid: string): void {
    ctx.meta.register({
      uuid,
      name: "max_amount_restriction",
      lifetime: MetadataLifetime.Always,
    });
  }
  fn.counter = LimitCounterTypeEnum.Amount;
  fn.priority = 33;
  return fn;
})();

export const watchForPersonMaxAmountByMonth: LimitStatelessStageHelper = (() => {
  function fn(
    ctx: StatelessContextInterface,
    uuid: string,
    target?: LimitTargetEnum,
  ): void {
    ctx.meta.register({
      uuid,
      name: "max_amount_restriction",
      scope: getTargetUuid(target!, ctx),
      lifetime: MetadataLifetime.Month,
    });
  }
  fn.counter = LimitCounterTypeEnum.Amount;
  fn.priority = 32;
  return fn;
})();

export const watchForPersonMaxAmountByYear: LimitStatelessStageHelper = (() => {
  function fn(
    ctx: StatelessContextInterface,
    uuid: string,
    target?: LimitTargetEnum,
  ): void {
    ctx.meta.register({
      uuid,
      name: "max_amount_restriction",
      scope: getTargetUuid(target!, ctx),
      lifetime: MetadataLifetime.Year,
    });
  }
  fn.counter = LimitCounterTypeEnum.Amount;
  fn.priority = 31;
  return fn;
})();

export const watchForGlobalMaxTrip: LimitStatelessStageHelper = (() => {
  function fn(ctx: StatelessContextInterface, uuid: string): void {
    ctx.meta.register({
      uuid,
      name: "max_trip_restriction",
      lifetime: MetadataLifetime.Always,
    });
  }
  fn.counter = LimitCounterTypeEnum.Trip;
  fn.priority = 23;
  return fn;
})();

export const watchForPersonMaxTripByMonth: LimitStatelessStageHelper = (() => {
  function fn(
    ctx: StatelessContextInterface,
    uuid: string,
    target?: LimitTargetEnum,
  ): void {
    ctx.meta.register({
      uuid,
      name: "max_trip_restriction",
      scope: getTargetUuid(target!, ctx),
      lifetime: MetadataLifetime.Month,
    });
  }
  fn.counter = LimitCounterTypeEnum.Trip;
  fn.priority = 22;
  return fn;
})();

export const watchForPersonMaxTripByDay: LimitStatelessStageHelper = (() => {
  function fn(
    ctx: StatelessContextInterface,
    uuid: string,
    target?: LimitTargetEnum,
  ): void {
    ctx.meta.register({
      uuid,
      name: "max_trip_restriction",
      scope: getTargetUuid(target!, ctx),
      lifetime: MetadataLifetime.Day,
    });
  }
  fn.counter = LimitCounterTypeEnum.Trip;
  fn.priority = 21;
  return fn;
})();

export const watchForPersonMaxDistinctTripByDay: LimitStatelessStageHelper = (() => {
  function fn(
    ctx: StatelessContextInterface,
    uuid: string,
    target?: LimitTargetEnum,
  ): void {
    ctx.meta.register({
      uuid,
      name: "max_trip_restriction",
      scope: getTargetUuid(target!, ctx),
      lifetime: MetadataLifetime.Day,
    });
    // a line without operator_trip_id is a trip on its own
    const tripId = ctx.carpool.operator_trip_id?.length
      ? ctx.carpool.operator_trip_id
      : ctx.carpool.operator_journey_id;
    ctx.meta.register({
      uuid: tripMarkerUuid(uuid),
      name: "distinct_trip_marker",
      // driver in the scope: a trip id shared by two drivers is an operator error, counted per driver
      scope: `${ctx.carpool.operator_id}.${ctx.carpool.driver_identity_key}.${tripId}`,
      lifetime: MetadataLifetime.Day,
    });
  }
  fn.counter = LimitCounterTypeEnum.DistinctTrip;
  fn.priority = 21;
  return fn;
})();

export const watchForPassengerMaxByTripByDay: LimitStatelessStageHelper = (() => {
  function fn(ctx: StatelessContextInterface, uuid: string): void {
    if ("operator_trip_id" in ctx.carpool && ctx.carpool.operator_trip_id?.length) {
      ctx.meta.register({
        uuid,
        name: "max_passenger_restriction",
        scope: `${ctx.carpool.operator_id}.${ctx.carpool.operator_trip_id}`,
        lifetime: MetadataLifetime.Day,
        carpoolValue: ctx.carpool.seats,
      });
    }
  }
  fn.counter = LimitCounterTypeEnum.Other;
  fn.priority = 10;
  return fn;
})();

export const watchForMaxPassengersPerDriverPerDay: LimitStatelessStageHelper = (() => {
  function fn(ctx: StatelessContextInterface, uuid: string): void {
    if ("driver_identity_key" in ctx.carpool && ctx.carpool.driver_identity_key?.length) {
      ctx.meta.register({
        uuid,
        name: "max_passenger_restriction",
        scope: ctx.carpool.driver_identity_key,
        lifetime: MetadataLifetime.Day,
        carpoolValue: ctx.carpool.seats,
      });
    }
  }
  fn.counter = LimitCounterTypeEnum.Other;
  fn.priority = 11;
  return fn;
})();

export const watchForMaxPassengersPerTrip: LimitStatelessStageHelper = (() => {
  function fn(ctx: StatelessContextInterface, uuid: string): void {
    if ("operator_trip_id" in ctx.carpool && ctx.carpool.operator_trip_id?.length) {
      ctx.meta.register({
        uuid,
        name: "max_passenger_restriction",
        scope: ctx.carpool.operator_trip_id,
        lifetime: MetadataLifetime.Carpool,
        carpoolValue: ctx.carpool.seats,
      });
    }
  }
  fn.counter = LimitCounterTypeEnum.Seats;
  fn.priority = 11;
  return fn;
})();

export function applyLimitOnStatefulStage(
  ctx: StatefulContextInterface,
  uuid: string,
  max: number,
  helper: LimitStatelessStageHelper,
): void {
  if (ctx.incentive.get() === 0) {
    return;
  }

  if (helper.counter === LimitCounterTypeEnum.DistinctTrip) {
    applyDistinctTripLimit(ctx, uuid, max);
    return;
  }

  const state = ctx.meta.get(uuid);
  if (state >= max) {
    // limit is reached
    ctx.incentive.set(0);
    return;
  }

  switch (helper.counter) {
    case LimitCounterTypeEnum.Seats: {
      const raw = ctx.meta.getRaw(uuid);
      const val = raw.carpoolValue as number;

      if (state + val > max) {
        ctx.meta.set(uuid, max);
        const allowedSeats = max - state;
        const seatIncentive = Math.floor(ctx.incentive.get() / (raw.carpoolValue as number));
        ctx.incentive.set(seatIncentive * allowedSeats);
        return;
      }

      ctx.meta.set(uuid, state + val);
      return;
    }
    case LimitCounterTypeEnum.Trip: {
      ctx.meta.set(uuid, state + 1);
      return;
    }
    case LimitCounterTypeEnum.Amount: {
      const inc = ctx.incentive.get();
      const delta = state + inc;
      if (delta >= max) {
        // limit will be reached, get diff
        ctx.meta.set(uuid, max);
        ctx.incentive.set(max - state);
        return;
      }
      ctx.meta.set(uuid, state + inc);
      return;
    }
    case LimitCounterTypeEnum.Other: {
      const raw = ctx.meta.getRaw(uuid);
      if (!raw.carpoolValue) {
        throw new MisconfigurationException("Missing carpool value");
      }

      ctx.meta.set(uuid, state + raw.carpoolValue);
      return;
    }
  }
}

function applyDistinctTripLimit(ctx: StatefulContextInterface, uuid: string, max: number): void {
  const state = ctx.meta.get(uuid);
  const markerUuid = tripMarkerUuid(uuid);
  // drafts computed before the marker existed have none: count each line
  const marker = ctx.meta.getRaw(markerUuid) ? ctx.meta.get(markerUuid) : undefined;

  if (marker === TRIP_COUNTED) return;
  if (marker === TRIP_REFUSED || state >= max) {
    if (marker !== undefined) ctx.meta.set(markerUuid, TRIP_REFUSED);
    ctx.incentive.set(0);
    return;
  }

  ctx.meta.set(uuid, state + 1);
  if (marker !== undefined) ctx.meta.set(markerUuid, TRIP_COUNTED);
}
