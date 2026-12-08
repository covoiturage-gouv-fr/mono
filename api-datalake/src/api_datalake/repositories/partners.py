"""Lectures de `app_partners.*` (rôle `datalake_partners_ro`). Valeurs toujours liées."""

from datetime import date


async def by_day(conn, campaign_id: int, start: date, end: date,
                 operator_id: int | None) -> list[dict]:
    sql = """
        SELECT start_date, operator_id,
               COALESCE(journeys, 0)::bigint AS journeys,
               COALESCE(incented_journeys, 0)::bigint AS incented_journeys,
               COALESCE(incentive_amount, 0)::bigint AS incentive_amount
        FROM app_partners.campaigns_by_day
        WHERE campaign_id = %s AND start_date BETWEEN %s AND %s
          AND (%s::int IS NULL OR operator_id = %s)
        ORDER BY start_date, operator_id
    """
    async with conn.cursor() as cur:
        await cur.execute(sql, (campaign_id, start, end, operator_id, operator_id))
        return await cur.fetchall()


async def by_month(conn, campaign_id: int, year: int | None,
                   operator_id: int | None) -> list[dict]:
    sql = """
        SELECT year, month, operator_id,
               COALESCE(journeys, 0)::bigint AS journeys,
               COALESCE(incented_journeys, 0)::bigint AS incented_journeys,
               COALESCE(incentive_amount, 0)::bigint AS incentive_amount
        FROM app_partners.campaigns_by_month
        WHERE campaign_id = %s
          AND (%s::int IS NULL OR year = %s)
          AND (%s::int IS NULL OR operator_id = %s)
        ORDER BY year, month, operator_id
    """
    async with conn.cursor() as cur:
        await cur.execute(sql, (campaign_id, year, year, operator_id, operator_id))
        return await cur.fetchall()
