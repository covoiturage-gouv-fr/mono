"""Statistiques des campagnes du tableau de bord partenaires, sur `zone_exposed`.

Reprend les requêtes de `JourneysRepository` de l'API Deno (routes `/v3/dashboard/{incentive,
operators}/{day,month}`), qui lisaient `dashboard_stats.campaigns_by_*` dans la base de l'API.
Toutes les valeurs sont liées ; les fragments interpolés sont figés.
"""

from typing import Literal

Period = Literal["day", "month"]

CAMPAIGN_IN_TERRITORY_SQL = (
    "SELECT 1 AS one FROM zone_exposed.campaign_territories "
    "WHERE campaign_id = %(campaign_id)s AND territory_id = %(territory_id)s LIMIT 1"
)

_SUMS = """
  sum(journeys)::bigint          AS journeys,
  sum(incented_journeys)::bigint AS incented_journeys,
  sum(incentive_amount)::bigint  AS incentive_amount"""


def _filters(period: Period, campaign_id: int, operator_id: int | None,
             args: dict) -> tuple[list[str], dict]:
    where = ["campaign_id = %(campaign_id)s"]
    params: dict = {"campaign_id": campaign_id}
    if operator_id is not None:
        where.append("operator_id = %(operator_id)s")
        params["operator_id"] = operator_id
    if period == "day":
        # Fenêtre de deux mois jusqu'à la date demandée (comportement de l'API Deno).
        where.append("start_date BETWEEN %(date)s::date - INTERVAL '2 months' AND %(date)s::date")
        params["date"] = args["date"]
    elif args.get("year") is not None:
        where.append("year = %(year)s")
        params["year"] = args["year"]
    return where, params


def build_incentive_query(period: Period, campaign_id: int, operator_id: int | None,
                          args: dict) -> tuple[str, dict]:
    where, params = _filters(period, campaign_id, operator_id, args)
    if period == "day":
        keys, table = "to_char(start_date, 'YYYY-MM-DD') AS start_date, campaign_id", "campaigns_by_day"
        group = "1, 2"
        order = "1"
    else:
        keys, table = "year, month, campaign_id", "campaigns_by_month"
        group = "1, 2, 3"
        order = "1, 2"
    sql = f"""
SELECT {keys},{_SUMS}
FROM zone_exposed.{table}
WHERE {" AND ".join(where)}
GROUP BY {group}
ORDER BY {order}"""
    return sql, params


def build_operators_query(period: Period, campaign_id: int, operator_id: int | None,
                          args: dict) -> tuple[str, dict]:
    where, params = _filters(period, campaign_id, operator_id, args)
    if period == "day":
        keys, table, order = "to_char(a.start_date, 'YYYY-MM-DD') AS start_date", "campaigns_by_day", "1, 2, 3"
    else:
        keys, table, order = "a.year, a.month", "campaigns_by_month", "1, 2, 3, 4"
    sql = f"""
SELECT
  {keys},
  a.campaign_id,
  a.operator_id,
  a.operator_name,
  a.journeys,
  a.incented_journeys,
  a.incentive_amount
FROM zone_exposed.{table} AS a
WHERE {" AND ".join("a." + w for w in where)}
ORDER BY {order}"""
    return sql, params


async def campaign_in_territory(conn, campaign_id: int, territory_id: int) -> bool:
    async with conn.cursor() as cur:
        await cur.execute(CAMPAIGN_IN_TERRITORY_SQL,
                          {"campaign_id": campaign_id, "territory_id": territory_id})
        return await cur.fetchone() is not None


async def fetch(conn, sql: str, params: dict) -> list[dict]:
    async with conn.cursor() as cur:
        await cur.execute(sql, params)
        return list(await cur.fetchall())
