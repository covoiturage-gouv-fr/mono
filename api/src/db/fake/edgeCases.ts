import { type Commune, type GeneratedCarpool, haversine, makeIdentity, monthsBefore } from "../synthetic/carpools.ts";
import { nameUuid } from "../synthetic/prng.ts";
import type { SyntheticProfile } from "../synthetic/types.ts";
import { FAKE_JOURNEY_PREFIX } from "./scales.ts";

export const EDGE_CASES = [
  "month_boundary",
  "min_distance",
  "max_distance",
  "too_short",
  "minor_passenger",
  "full_car",
  "late_declaration",
  "terms_violation",
  "received",
  "failed",
  "class_a",
] as const;
export type EdgeCase = (typeof EDGE_CASES)[number];

export type EdgeCarpool = Omit<GeneratedCarpool, "status" | "anomaly" | keyof Statuses> & Statuses & {
  edge_case: EdgeCase;
  passenger_over_18: boolean;
};

interface Statuses {
  acquisition_status: string;
  fraud_status: string;
  anomaly_status: string;
}

const OK: Statuses = { acquisition_status: "processed", fraud_status: "passed", anomaly_status: "passed" };

function iso(date: Date, seconds = 0): string {
  return new Date(date.getTime() + seconds * 1000).toISOString();
}

/** Cas limites, un jeu par territoire, dans le dernier mois avant la date de référence */
export function generateEdgeCases(
  profile: SyntheticProfile,
  referenceDate: Date,
  communes: Record<string, Commune[]>,
): EdgeCarpool[] {
  const [month] = monthsBefore(referenceDate, 1);
  const operatorIndex = new Map(profile.operators.map((o, i) => [o.key, i]));

  return profile.territories.flatMap((territory) => {
    const pool = communes[territory.key] ?? [];
    if (!pool.length) throw new Error(`Aucune commune pour le territoire '${territory.key}'`);
    const operator = territory.operators[0];
    const identity = (i: number) => makeIdentity(profile.seed, operator, i, operatorIndex.get(operator) ?? 0);
    const from = pool[0];
    const to = pool[1] ?? pool[0];
    const start = new Date(Date.UTC(month.getUTCFullYear(), month.getUTCMonth(), 10, 6, 30));

    return EDGE_CASES.map((edge_case, i): EdgeCarpool => {
      const id = `${territory.key}-${edge_case}`;
      const trip: EdgeCarpool = {
        edge_case,
        operator,
        territory: territory.key,
        ...OK,
        uuid: nameUuid(`${profile.seed}:edge:${id}`),
        operator_journey_id: `${FAKE_JOURNEY_PREFIX}edge-${id}`,
        operator_trip_id: `${FAKE_JOURNEY_PREFIX}edge-trip-${id}`,
        operator_class: "C",
        start_datetime: iso(start, i * 3_600),
        end_datetime: iso(start, i * 3_600 + 1_200),
        created_at: iso(start, i * 3_600 + 7_200),
        start_lon: from.lon,
        start_lat: from.lat,
        start_geo_code: from.arr,
        end_lon: to.lon,
        end_lat: to.lat,
        end_geo_code: to.arr,
        distance: Math.max(Math.round(haversine(from, to) * 1.3), 5_000),
        driver: identity(i * 2),
        passenger: identity(i * 2 + 1),
        passenger_seats: 1,
        passenger_contribution: 200,
        driver_revenue: 200,
        passenger_over_18: true,
      };

      switch (edge_case) {
        case "month_boundary": {
          // 23:59:30 à Paris (UTC+1) la veille du mois de référence
          const boundary = new Date(referenceDate.getTime() - 3_600_000 - 30_000);
          return {
            ...trip,
            start_datetime: iso(boundary),
            end_datetime: iso(boundary, 1_200),
            created_at: iso(boundary, 3_600),
          };
        }
        case "min_distance":
          return { ...trip, distance: 2_000 };
        case "max_distance":
          return { ...trip, distance: 80_000, end_datetime: iso(start, i * 3_600 + 3_600) };
        case "too_short":
          return { ...trip, distance: 500, end_geo_code: from.arr, end_lon: from.lon, end_lat: from.lat };
        case "minor_passenger":
          return { ...trip, passenger_over_18: false };
        case "full_car":
          return { ...trip, passenger_seats: 4, passenger_contribution: 0, driver_revenue: 0 };
        case "late_declaration":
          return { ...trip, created_at: iso(start, i * 3_600 + 30 * 86_400) };
        case "terms_violation":
          return { ...trip, acquisition_status: "terms_violation_error", fraud_status: "pending" };
        case "received":
          return { ...trip, acquisition_status: "received", fraud_status: "pending", anomaly_status: "pending" };
        case "failed":
          return { ...trip, acquisition_status: "failed", fraud_status: "pending", anomaly_status: "pending" };
        case "class_a":
          return { ...trip, operator_class: "A" };
      }
    });
  });
}
