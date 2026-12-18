import type pg from "pg";
import sql from "#/lib/pg/sql.ts";
import type { IncentiveRow } from "./compare.ts";

export type Queryable = Pick<pg.Pool, "query">;

// Rendu UTC explicite : les deux bases n'ont pas forcément le même TimeZone de session.
export async function fetchIncentives(db: Queryable, from: string, to: string): Promise<IncentiveRow[]> {
  const { rows } = await db.query<IncentiveRow>(sql`
    SELECT
      policy_id,
      operator_id,
      operator_journey_id,
      to_char(datetime AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS start_datetime,
      amount,
      status::text AS status
    FROM policy.incentives
    WHERE datetime >= ${from}::timestamptz AND datetime < ${to}::timestamptz
    ORDER BY policy_id, operator_id, operator_journey_id
  `);
  return rows;
}
