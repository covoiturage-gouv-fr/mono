"""Requêtes des endpoints observatoire agrégés (flux, occupation, distribution,
incentive, keyfigures, infra) sur la zone exposée.

Porté depuis `api/src/pdc/services/observatory/providers/*`. Chaque `build_*`
renvoie `(sql, params)` — pur et testable sans base. Les valeurs sont liées
(`%(...)s`) ; `type`/`observe`/`indic` sont des noms de colonnes interpolés,
validés par allowlist avant d'arriver ici (défense contre l'injection).

Différences structurelles avec le legacy, assumées et documentées :
- Les modèles exposés `occupation_*`, `incentive_*`, `users_*` proviennent de
  `territory_month_<type>_both` : ils n'ont **pas** de dimension `direction`
  (direction = `both` seulement). Le filtre `direction` legacy est donc ignoré
  pour ces familles ; `direction='both'` est émis en dur pour préserver la forme.
- Le grain `trimester` (param API) mappe la table `_quarter` (colonne `quarter`).
"""

from ..helpers import check_observe_param, check_territory_param
from ..observatory_sql import (
    CUSTOM_PERIMETERS_TABLE, IN_PERIMETER, PERIMETERS_TABLE, perimeter_codes_cte,
    perimeter_in_subquery, resolve_grain,
)

# indics interpolés (noms de colonnes) -> allowlist par famille, fallback legacy.
_FLUX_INDICS = ("journeys", "passengers", "distance", "duration")
_OCCUPATION_INDICS = ("journeys", "trips", "has_incentive", "occupation_rate")


def _check_indic(indic: str | None, allowed: tuple[str, ...]) -> str:
    return indic if indic in allowed else "journeys"


def normalize_flux_indic(indic: str | None) -> str:
    """indic de flux normalisé (allowlist) — pour la clé de cache et le SQL."""
    return _check_indic(indic, _FLUX_INDICS)


def normalize_occupation_indic(indic: str | None) -> str:
    return _check_indic(indic, _OCCUPATION_INDICS)


async def fetch(conn, sql: str, params: dict) -> list[dict]:
    async with conn.cursor() as cur:
        await cur.execute(sql, params)
        return list(await cur.fetchall())


# --------------------------------------------------------------------------- #
# FLUX
# --------------------------------------------------------------------------- #

def build_flux(type_: str, observe: str, code: str, year: int,
               month: int | None = None, trimester: int | None = None,
               semester: int | None = None) -> tuple[str, dict]:
    """Flux OD entre territoires (porté de getFlux)."""
    observe = check_observe_param(observe)
    type_ = check_territory_param(type_)
    suffix, tcol, tval = resolve_grain(month, trimester, semester)
    cte = perimeter_codes_cte(observe, type_)

    where = [
        "type = %(observe)s",
        "(distance / journeys) <= 80",
        f"({IN_PERIMETER.format(col='territory_1')} OR {IN_PERIMETER.format(col='territory_2')})",
        "territory_1 <> territory_2",
        "year = %(year)s",
    ]
    params = {"year": year, "code": code, "observe": observe}
    if tcol:
        where.append(f"{tcol} = %(tval)s")
        params["tval"] = tval
    sql = f"""
      {cte}
      SELECT
        l_territory_1 AS ter_1, lng_1, lat_1,
        l_territory_2 AS ter_2, lng_2, lat_2,
        passengers, trips, distance, duration,
        (SELECT m.car_workers FROM zone_exposed.observatory_mobpro_od AS m
          WHERE m.type = %(observe)s
            AND m.territory_1 = od.territory_1 AND m.territory_2 = od.territory_2
        ) AS car_workers
      FROM zone_exposed.od_{suffix} AS od
      WHERE {' AND '.join(where)}
    """
    return sql, params


def build_best_flux(type_: str, code: str, year: int, limit: int = 10,
                    month: int | None = None, trimester: int | None = None,
                    semester: int | None = None) -> tuple[str, dict]:
    """Meilleurs flux d'un territoire (porté de getBestFlux). Périmètre = grain com."""
    type_ = check_territory_param(type_)
    suffix, tcol, tval = resolve_grain(month, trimester, semester)
    cte = perimeter_codes_cte("com", type_)

    where = [
        "year = %(year)s",
        "type = 'com'",
        f"({IN_PERIMETER.format(col='territory_1')} OR {IN_PERIMETER.format(col='territory_2')})",
    ]
    params = {"year": year, "code": code, "limit": limit}
    if tcol:
        where.append(f"{tcol} = %(tval)s")
        params["tval"] = tval
    sql = f"""
      {cte}
      SELECT DISTINCT territory_1, l_territory_1, territory_2, l_territory_2, journeys
      FROM zone_exposed.od_{suffix}
      WHERE {' AND '.join(where)}
      ORDER BY journeys DESC
      LIMIT %(limit)s
    """
    return sql, params


def _until_month(tcol: str | None, until_ym: int | None) -> tuple[str, dict]:
    """Borne `AND year * 12 + month <= until_ym`, au grain mois seulement."""
    if tcol != "month" or until_ym is None:
        return "", {}
    return "AND year * 12 + month <= %(until_ym)s", {"until_ym": until_ym}


def build_evol_flux(type_: str, code: str, indic: str, past: int = 2,
                    month: int | None = None, trimester: int | None = None,
                    semester: int | None = None,
                    until_ym: int | None = None) -> tuple[str, dict]:
    """Évolution temporelle d'un indicateur de flux (porté de getEvolFlux).

    Pas de jointure périmètre : filtre direct territory_1/territory_2 = code.
    `has_incentive` (indic legacy) n'existe pas dans od_* -> retombe sur journeys.
    """
    type_ = check_territory_param(type_)
    indic = _check_indic(indic, _FLUX_INDICS)
    suffix, tcol, _ = resolve_grain(month, trimester, semester)
    limit = past * 12 + 1

    cols = ["year", f"sum({indic}::numeric) AS {indic}"]
    group = ["year"]
    if tcol:
        cols.append(tcol)
        group.append(tcol)
    if indic == "distance":
        cols.append("sum(journeys) AS journeys")
    until, until_params = _until_month(tcol, until_ym)
    sql = f"""
      SELECT {', '.join(cols)}
      FROM zone_exposed.od_{suffix}
      WHERE type = %(type)s AND (territory_1 = %(code)s OR territory_2 = %(code)s) {until}
      GROUP BY {', '.join(group)}
      ORDER BY ({', '.join(group)}) DESC
      LIMIT %(limit)s
    """
    return sql, {"type": type_, "code": code, "limit": limit, **until_params}


# --------------------------------------------------------------------------- #
# OCCUPATION
# --------------------------------------------------------------------------- #

def build_occupation(type_: str, observe: str, code: str, year: int,
                     month: int | None = None, trimester: int | None = None,
                     semester: int | None = None) -> tuple[str, dict]:
    """Taux d'occupation par territoire (porté de getOccupation), avec la population
    au dernier millésime pour les ratios par habitant.

    Le modèle exposé est `both`-only : le filtre `direction` legacy est ignoré.
    """
    observe = check_observe_param(observe)
    type_ = check_territory_param(type_)
    suffix, tcol, tval = resolve_grain(month, trimester, semester)
    perim = perimeter_in_subquery(observe, type_)

    where = [
        "year = %(year)s",
        "type = %(observe)s",
        f"code IN {perim}",
    ]
    params = {"year": year, "code": code, "observe": observe}
    if tcol:
        where.append(f"{tcol} = %(tval)s")
        params["tval"] = tval
    sql = f"""
      SELECT year, type, code, libelle, journeys, trips, occupation_rate, pop, geom,
        (SELECT m.car_workers FROM zone_exposed.observatory_mobpro_territory AS m
          WHERE m.type = o.type AND m.code = o.code
        ) AS car_workers
      FROM zone_exposed.occupation_{suffix} AS o
      WHERE {' AND '.join(where)}
    """
    return sql, params


def build_best_territories(type_: str, observe: str, code: str, year: int,
                           limit: int = 10, month: int | None = None,
                           trimester: int | None = None,
                           semester: int | None = None) -> tuple[str, dict]:
    """Meilleurs territoires par trajets (porté de getBestTerritories, direction=both)."""
    observe = check_observe_param(observe)
    type_ = check_territory_param(type_)
    suffix, tcol, tval = resolve_grain(month, trimester, semester)
    perim = perimeter_in_subquery(observe, type_)

    where = [
        "year = %(year)s",
        "type = %(observe)s",
        f"code IN {perim}",
    ]
    params = {"year": year, "code": code, "limit": limit, "observe": observe}
    if tcol:
        where.append(f"{tcol} = %(tval)s")
        params["tval"] = tval
    sql = f"""
      SELECT code, libelle, journeys, pop
      FROM zone_exposed.occupation_{suffix}
      WHERE {' AND '.join(where)}
      ORDER BY journeys DESC
      LIMIT %(limit)s
    """
    return sql, params


def build_evol_occupation(type_: str, code: str, indic: str, past: int = 2,
                          month: int | None = None, trimester: int | None = None,
                          semester: int | None = None,
                          until_ym: int | None = None) -> tuple[str, dict]:
    """Évolution temporelle d'un indicateur d'occupation (porté, direction=both)."""
    type_ = check_territory_param(type_)
    indic = _check_indic(indic, _OCCUPATION_INDICS)
    suffix, tcol, _ = resolve_grain(month, trimester, semester)
    limit = past * 12 + 1

    cols = ["year", f"{indic}::float AS {indic}"]
    order = ["year"]
    if tcol:
        cols.append(tcol)
        order.append(tcol)
    until, until_params = _until_month(tcol, until_ym)
    sql = f"""
      SELECT {', '.join(cols)}
      FROM zone_exposed.occupation_{suffix}
      WHERE type = %(type)s AND code = %(code)s {until}
      ORDER BY ({', '.join(order)}) DESC
      LIMIT %(limit)s
    """
    return sql, {"type": type_, "code": code, "limit": limit, **until_params}


# --------------------------------------------------------------------------- #
# DISTRIBUTION
# --------------------------------------------------------------------------- #

def _distribution(column: str, type_: str, code: str, year: int, direction: str | None,
                  month, trimester, semester) -> tuple[str, dict]:
    type_ = check_territory_param(type_)
    suffix, tcol, tval = resolve_grain(month, trimester, semester)
    where = ["year = %(year)s", "type = %(type)s", "code = %(code)s"]
    params = {"year": year, "type": type_, "code": code}
    if direction is not None:
        where.append("direction = %(direction)s")
        params["direction"] = direction
    if tcol:
        where.append(f"{tcol} = %(tval)s")
        params["tval"] = tval
    sql = f"""
      SELECT code, libelle, direction, {column}
      FROM zone_exposed.distribution_{suffix}
      WHERE {' AND '.join(where)}
    """
    return sql, params


def build_journeys_by_hours(type_: str, code: str, year: int,
                            month=None, trimester=None, semester=None) -> tuple[str, dict]:
    """Distribution horaire (porté de getJourneysByHours). Toutes directions."""
    return _distribution("hours", type_, code, year, None, month, trimester, semester)


def build_journeys_by_distances(type_: str, code: str, year: int, direction: str,
                                month=None, trimester=None, semester=None) -> tuple[str, dict]:
    """Distribution kilométrique (porté de getJourneysByDistances). Direction requise."""
    return _distribution("distances", type_, code, year, direction, month, trimester, semester)


# --------------------------------------------------------------------------- #
# INCENTIVE
# --------------------------------------------------------------------------- #

def build_incentive(type_: str, code: str, year: int,
                    month=None, trimester=None, semester=None) -> tuple[str, dict]:
    """Répartition des incitations (porté de getIncentive, direction=both).

    collectivite / operateur / autres comptent des lignes d'incitation (un trajet financé
    par deux financeurs y figure deux fois) : gardés pour l'ancien front. Les carpools_*
    sont des groupes de trajets disjoints, dont la somme avec no_incentive fait carpools.
    """
    type_ = check_territory_param(type_)
    suffix, tcol, tval = resolve_grain(month, trimester, semester)
    where = ["year = %(year)s", "type = %(type)s", "code = %(code)s"]
    params = {"year": year, "type": type_, "code": code}
    if tcol:
        where.append(f"{tcol} = %(tval)s")
        params["tval"] = tval
    sql = f"""
      SELECT code, libelle, 'both'::text AS direction, collectivite, operateur, autres, no_incentive,
             carpools, carpools_collectivite_only, carpools_collectivite_operator,
             carpools_operator_only, carpools_other
      FROM zone_exposed.incentive_{suffix}
      WHERE {' AND '.join(where)}
    """
    return sql, params


# --------------------------------------------------------------------------- #
# KEYFIGURES (recomposition, direction=both)
# --------------------------------------------------------------------------- #

# Mois de la période (behaviour_month n'existe qu'au mois).
_MONTHS_OF_PERIOD = {
    "month": "AND month = %(tval)s",
    "quarter": "AND (month - 1) / 3 + 1 = %(tval)s",
    "semester": "AND (month - 1) / 6 + 1 = %(tval)s",
}


def build_keyfigures(type_: str, code: str, year: int,
                     month=None, trimester=None, semester=None) -> tuple[str, dict]:
    """Chiffres clés d'un territoire (recomposition — pas de modèle exposé dédié).

    Compose od_* (passengers/distance/duration sommés + intra), occupation_*
    (journeys, occupation_rate, has_incentive), users_* (new_drivers/passengers) et
    behaviour_month : `new_users` = primo tous rôles, sans double compte d'un usager
    primo conducteur et passager. Il s'additionne : somme des mois de la période.
    Direction `both` uniquement (modèles exposés sans dimension direction).
    """
    type_ = check_territory_param(type_)
    suffix, tcol, tval = resolve_grain(month, trimester, semester)

    od_time = f"AND {tcol} = %(tval)s" if tcol else ""
    occ_time = f"AND o.{tcol} = %(tval)s" if tcol else ""
    users_join_time = f"AND u.{tcol} = o.{tcol}" if tcol else ""
    behaviour_time = _MONTHS_OF_PERIOD[tcol] if tcol else ""
    params = {"year": year, "type": type_, "code": code}
    if tcol:
        params["tval"] = tval

    sql = f"""
      WITH od_agg AS (
        SELECT
          sum(passengers)::int AS passengers,
          sum(distance)::int   AS distance,
          sum(duration)::int   AS duration
        FROM zone_exposed.od_{suffix}
        WHERE type = %(type)s AND year = %(year)s {od_time}
          AND (territory_1 = %(code)s OR territory_2 = %(code)s)
      ),
      intra AS (
        SELECT sum(journeys)::int AS intra_journeys
        FROM zone_exposed.od_{suffix}
        WHERE type = %(type)s AND year = %(year)s {od_time}
          AND territory_1 = %(code)s AND territory_2 = %(code)s
      ),
      behaviour AS (
        SELECT sum(new_users)::int AS new_users
        FROM zone_exposed.behaviour_month
        WHERE type = %(type)s AND code = %(code)s AND role = 'any'
          AND year = %(year)s {behaviour_time}
      )
      SELECT
        o.code, o.libelle, 'both'::text AS direction,
        od_agg.passengers, od_agg.distance, od_agg.duration,
        o.journeys::int AS journeys,
        o.trips::int AS trips,
        intra.intra_journeys,
        o.has_incentive::int AS has_incentive,
        o.occupation_rate::float AS occupation_rate,
        u.new_drivers::int AS new_drivers,
        u.new_passengers::int AS new_passengers,
        behaviour.new_users
      FROM zone_exposed.occupation_{suffix} o
      LEFT JOIN zone_exposed.users_{suffix} u
        ON u.type = o.type AND u.year = o.year AND u.code = o.code {users_join_time}
      CROSS JOIN od_agg
      CROSS JOIN intra
      CROSS JOIN behaviour
      WHERE o.type = %(type)s AND o.code = %(code)s AND o.year = %(year)s {occ_time}
    """
    return sql, params


# --------------------------------------------------------------------------- #
# COMPORTEMENTS (behaviour_month, cohorts_month) — grain mois seulement
# --------------------------------------------------------------------------- #

def build_behaviour(type_: str, code: str, year: int, month: int) -> tuple[str, dict]:
    """Indicateurs usager du mois, une ligne par rôle (driver, passenger, any)."""
    type_ = check_territory_param(type_)
    sql = """
      SELECT year, month, type, code, libelle, role, active_users, new_users,
        new_territory_users, regular_users, carpools, regular_carpools,
        carpools_q1, carpools_median, carpools_q3, seniority_median_months,
        seniority_lt_3m, seniority_3_6m, seniority_6_12m, seniority_12_24m,
        seniority_24m_plus, cohort_3m_size, cohort_3m_retained, retention_3m
      FROM zone_exposed.behaviour_month
      WHERE type = %(type)s AND code = %(code)s
        AND year = %(year)s AND month = %(month)s
      ORDER BY role
    """
    return sql, {"type": type_, "code": code, "year": year, "month": month}


def build_evol_behaviour(type_: str, code: str, role: str, past: int = 2,
                         max_ym: int | None = None,
                         until_ym: int | None = None) -> tuple[str, dict]:
    """Série mensuelle (past années + 1 mois) d'un rôle, arrêtée au mois choisi
    (until_ym) sans dépasser la publication (max_ym)."""
    type_ = check_territory_param(type_)
    if until_ym is not None:
        max_ym = until_ym if max_ym is None else min(until_ym, max_ym)
    params = {"type": type_, "code": code, "role": role, "limit": past * 12 + 1}
    published = ""
    if max_ym is not None:
        published = "AND year * 12 + month <= %(max_ym)s"
        params["max_ym"] = max_ym
    sql = f"""
      SELECT year, month, active_users, new_users, new_territory_users,
        regular_users, carpools, regular_carpools, carpools_median,
        seniority_median_months, retention_3m
      FROM zone_exposed.behaviour_month
      WHERE type = %(type)s AND code = %(code)s AND role = %(role)s {published}
      ORDER BY year DESC, month DESC
      LIMIT %(limit)s
    """
    return sql, params


def build_cohorts(type_: str, code: str, role: str, year: int, month: int,
                  max_ym: int | None = None) -> tuple[str, dict]:
    """Cohortes arrivées dans les 12 mois avant (year, month), points k = 1, 3, 6, 12
    observés jusqu'à ce mois, sans dépasser la publication. EPCI et au-delà."""
    type_ = check_territory_param(type_)
    until = year * 12 + month
    if max_ym is not None:
        until = min(until, max_ym)
    sql = """
      SELECT cohort_year, cohort_month, k, year, month,
        cohort_size, retained_users, retention
      FROM zone_exposed.cohorts_month
      WHERE type = %(type)s AND code = %(code)s AND role = %(role)s
        AND cohort_year * 12 + cohort_month >= %(until_ym)s - 12
        AND year * 12 + month <= %(until_ym)s
      ORDER BY cohort_year, cohort_month, k
    """
    return sql, {"type": type_, "code": code, "role": role, "until_ym": until}


# --------------------------------------------------------------------------- #
# TERRITOIRE (parents, population, surface)
# --------------------------------------------------------------------------- #

# Échelons supérieurs d'un territoire, du plus proche au plus large. L'AOM
# n'englobe pas l'EPCI : elle n'est le parent que d'une commune.
TERRITORY_PARENTS = {
    "com": ("epci", "aom", "dep", "reg", "country"),
    "epci": ("dep", "reg", "country"),
    "aom": ("dep", "reg", "country"),
    "dep": ("reg", "country"),
    "reg": ("country",),
    "country": (),
    "custom": (),
}

_TERRITORY_LEVELS = ("arr", "com", "epci", "aom", "dep", "reg", "country")


def build_territory(type_: str, code: str) -> tuple[str, dict]:
    """Population, surface et libellés par échelon des communes du territoire,
    au dernier millésime. Une ligne par (échelon, code)."""
    type_ = check_territory_param(type_)
    if type_ == "custom":
        match = f"""p.arr IN (
          SELECT arr FROM {CUSTOM_PERIMETERS_TABLE}
          WHERE year = v.year AND code = %(code)s
        )"""
    elif type_ == "com":
        match = "(p.arr = %(code)s OR p.com = %(code)s)"
    else:
        match = f"p.{type_} = %(code)s"
    levels = ",\n          ".join(f"('{lv}', c.{lv}, c.l_{lv})" for lv in _TERRITORY_LEVELS)
    sql = f"""
      WITH v AS (SELECT max(year) AS year FROM {PERIMETERS_TABLE}),
      -- Paris, Lyon, Marseille : la ligne commune double ses arrondissements.
      with_arr AS (
        SELECT DISTINCT p2.com FROM {PERIMETERS_TABLE} AS p2, v
        WHERE p2.year = v.year AND p2.arr <> p2.com
      ),
      communes AS (
        SELECT p.*
        FROM {PERIMETERS_TABLE} AS p, v
        WHERE p.year = v.year AND {match}
          AND p.arr NOT IN (SELECT com FROM with_arr)
      )
      SELECT l.level, l.code, l.libelle, sum(c.pop) AS pop, sum(c.surface) AS surface
      FROM communes AS c
      CROSS JOIN LATERAL (VALUES
          {levels}
      ) AS l(level, code, libelle)
      GROUP BY l.level, l.code, l.libelle
    """
    return sql, {"code": code}


def summarize_territory(type_: str, code: str, rows: list[dict]) -> dict | None:
    """Territoire, sa population, sa surface et ses parents ; parent = code le plus
    peuplé de l'échelon (un EPCI peut couvrir deux départements)."""
    if not rows:
        return None
    by_level: dict[str, list[dict]] = {}
    for r in rows:
        by_level.setdefault(r["level"], []).append(r)
    # Toutes les communes ont un pays : ses lignes couvrent tout le territoire.
    total = by_level.get("country", rows)
    own = next(
        (r for lv in (type_, "arr") for r in by_level.get(lv, []) if r["code"] == code),
        None,
    )
    parents = []
    for level in TERRITORY_PARENTS.get(type_, ()):
        candidates = [r for r in by_level.get(level, []) if r["code"] is not None and r["code"] != code]
        if candidates:
            top = max(candidates, key=lambda r: float(r["pop"] or 0))
            parents.append({"type": level, "code": top["code"], "libelle": top["libelle"]})
    # Un arrondissement a sa commune pour premier parent.
    if type_ == "com" and own is not None and own["level"] == "arr":
        com = next((r for r in by_level.get("com", []) if r["code"] != code), None)
        if com is not None:
            parents.insert(0, {"type": "com", "code": com["code"], "libelle": com["libelle"]})
    return {
        "type": type_,
        "code": code,
        "libelle": own["libelle"] if own else None,
        "pop": sum(int(r["pop"] or 0) for r in total),
        "surface": sum(float(r["surface"] or 0) for r in total),
        "parents": parents,
    }


# --------------------------------------------------------------------------- #
# COMPARAISON (territoire et références englobantes)
# --------------------------------------------------------------------------- #

# Régions AOM : dans perimeters, leur code AOM est un SIREN et leur libellé n'est pas
# toujours celui de la région (« Nouvelle Aquitaine », « Collectivité de Corse »).
REGIONAL_AOM = frozenset({
    "239730013", "234500023", "200053726", "200053403", "200053742", "200052264",
    "234400034", "233500016", "200053759", "200053791", "200053767", "231300021",
    "200076958",
})

COMPARE_REFERENCES = {
    "com": ("epci", "aom", "dep", "country"),
    "epci": ("aom", "dep", "country"),
    "aom": ("dep", "reg", "country"),
    "dep": ("reg", "country"),
    "reg": ("country",),
    "custom": ("country",),
    "country": (),
}

COMPARE_LEVELS = ("epci", "aom", "dep", "reg", "country")

_REFERENCE_LABELS = {"epci": "EPCI", "aom": "AOM", "dep": "Département", "reg": "Région", "country": "France"}


def reference_candidates(code: str, rows: list[dict]) -> dict[str, dict]:
    """Par échelon, le code qui couvre le plus d'habitants du territoire."""
    best: dict[str, dict] = {}
    for r in rows:
        if r["code"] is None or r["code"] == code:
            continue
        cur = best.get(r["level"])
        if cur is None or float(r["pop"] or 0) > float(cur["pop"] or 0):
            best[r["level"]] = r
    return best


def compare_references(type_: str, code: str, rows: list[dict],
                       pops: dict[tuple[str, str], int]) -> list[dict]:
    """Références d'un territoire, de la plus proche à la France. `rows` : lignes de
    build_territory (population du territoire par échelon) ; `pops` : population
    totale de chaque référence. L'AOM n'est gardée que si elle est plus peuplée que
    l'EPCI : à population égale, elle a le même périmètre."""
    candidates = reference_candidates(code, rows)
    own_pop = sum(int(r["pop"] or 0) for r in rows if r["level"] == "country")
    epci = candidates.get("epci")
    out = []
    for level in COMPARE_REFERENCES.get(type_, ()):
        c = candidates.get(level)
        if c is None:
            continue
        pop = pops.get((level, c["code"]))
        label = _REFERENCE_LABELS[level]
        if level == "aom":
            base = pops.get(("epci", epci["code"])) if type_ == "com" and epci else own_pop
            if pop is None or base is None or pop <= base:
                continue
            if c["code"] in REGIONAL_AOM:
                label = "Région (AOM)"
            elif type_ != "com" and int(c["pop"] or 0) < own_pop:
                label = "AOM principale"
        out.append({"type": level, "code": c["code"], "libelle": c["libelle"], "label": label, "pop": pop})
    return out


def build_mobpro(keys: list[tuple[str, str]]) -> tuple[str, dict]:
    """Actifs domicile-travail INSEE des territoires (type, code), en une requête."""
    sql = """
      SELECT type, code, workers, car_workers, car_share
      FROM zone_exposed.observatory_mobpro_territory
      WHERE (type, code) IN (SELECT * FROM unnest(%(types)s::text[], %(codes)s::text[]))
    """
    return sql, {"types": [t for t, _ in keys], "codes": [c for _, c in keys]}


def attach_mobpro(entries: list[dict], rows: list[dict]) -> None:
    """`mobpro` de chaque entrée ; None si le territoire manque au recensement."""
    found = {(r["type"], r["code"]): r for r in rows}
    for e in entries:
        r = found.get((e["type"], e["code"]))
        e["mobpro"] = r and {k: r[k] for k in ("workers", "car_workers", "car_share")}


def build_population(codes: dict[str, str]) -> tuple[str, dict]:
    """Population totale, au dernier millésime, d'un code par échelon ({échelon: code})."""
    parts = [
        f"SELECT '{level}'::text AS level, {level} AS code, sum(pop)::int AS pop "
        f"FROM communes WHERE {level} = %({level})s GROUP BY {level}"
        for level in COMPARE_LEVELS if level in codes
    ]
    sql = f"""
      WITH v AS (SELECT max(year) AS year FROM {PERIMETERS_TABLE}),
      with_arr AS (
        SELECT DISTINCT p2.com FROM {PERIMETERS_TABLE} AS p2, v
        WHERE p2.year = v.year AND p2.arr <> p2.com
      ),
      communes AS (
        SELECT p.* FROM {PERIMETERS_TABLE} AS p, v
        WHERE p.year = v.year AND p.arr NOT IN (SELECT com FROM with_arr)
      )
      {" UNION ALL ".join(parts)}
    """
    return sql, {lv: codes[lv] for lv in COMPARE_LEVELS if lv in codes}


def build_territory_contour(type_: str, code: str) -> tuple[str, dict]:
    """Contour d'un territoire au dernier millésime, en GeoJSON : union des
    `geom_simple` de ses communes (perimeters_agg, custom_perimeters_agg)."""
    type_ = check_territory_param(type_)
    sql = """
      SELECT ST_AsGeoJSON(geom, 5)::json AS geom
      FROM zone_exposed.observatory_territory_contours
      WHERE type = %(type)s AND code = %(code)s
      ORDER BY year DESC
      LIMIT 1
    """
    return sql, {"type": type_, "code": code}


# --------------------------------------------------------------------------- #
# INFRA (aires de covoiturage)
# --------------------------------------------------------------------------- #

def build_aires_covoiturage(type_: str, code: str | None = None) -> tuple[str, dict]:
    """Aires de covoiturage ouvertes (porté de getAiresCovoiturage).

    Lit `zone_exposed.aires_covoiturage` (déjà filtré ouvert=true, geom en GeoJSON).
    Filtre territorial optionnel via `observatory_perimeters` (comme geo.perimeters).
    """
    type_ = check_territory_param(type_)
    where = ["true"]
    params: dict = {}
    if code:
        table, match = (
            ("zone_exposed.observatory_custom_perimeters", "code")
            if type_ == "custom" else ("zone_exposed.observatory_perimeters", type_)
        )
        where.append(f"""insee IN (
          SELECT arr FROM {table}
          WHERE year = (SELECT max(year) FROM zone_exposed.observatory_perimeters)
            AND {match} = %(code)s
        )""")
        params["code"] = code
    sql = f"""
      SELECT id_lieu, nom_lieu, com_lieu, type, date_maj,
             nbre_pl, nbre_pmr, duree, horaires, proprio, lumiere, geom
      FROM zone_exposed.aires_covoiturage
      WHERE {' AND '.join(where)}
    """
    return sql, params


# --------------------------------------------------------------------------- #
# CONTRÔLE DES TRAJETS (national, par année)
# --------------------------------------------------------------------------- #

def build_control(max_ym: int | None) -> tuple[str, dict]:
    """Trajets écartés au contrôle, au national par année : jamais par territoire.

    Années dont décembre est publié seulement (`max_ym` = year * 12 + month du dernier mois publié).
    """
    where, params = "", {}
    if max_ym is not None:
        where, params = "WHERE year * 12 + 12 <= %(max_ym)s", {"max_ym": max_ym}
    sql = f"""
      SELECT year, months, carpools, carpools_invalid, invalid_share, carpools_fraud,
             carpools_anomaly, carpools_terms_violation, avoided_incentives_euros
      FROM zone_exposed.observatory_control_year
      {where}
      ORDER BY year
    """
    return sql, params


# --------------------------------------------------------------------------- #
# CARTE DES FLUX PAR TRONÇON (tuiles vectorielles)
# --------------------------------------------------------------------------- #

EDGE_FLOWS_TABLE = "zone_exposed.edge_flows_map"
TILE_EXTENT = 4096
# Demi-circonférence de l'équateur en EPSG:3857.
_MERCATOR_HALF = 20037508.342789244


def edge_min_class(z: int) -> int:
    """Classe minimale affichée : aux petits zooms, seuls les tronçons chargés.

    Classes de edge_flows_map : 1 (10 trajets) … 6 (3 000 et plus).
    """
    if z <= 5:
        return 4
    if z <= 7:
        return 3
    if z <= 9:
        return 2
    return 1


def build_edge_tile(z: int, x: int, y: int, year: int, month: int | None) -> tuple[str, dict]:
    """Tuile MVT (couche edge_flows, attribut flow_class) d'une période.

    Géométrie simplifiée au pixel de la tuile avant ST_AsMVTGeom, qui découpe et
    quantifie. Année complète : month NULL dans edge_flows_map.
    """
    pixel = 2 * _MERCATOR_HALF / (2 ** z) / TILE_EXTENT
    period = "f.month = %(month)s" if month is not None else "f.month IS NULL"
    sql = f"""
        WITH bounds AS (
          SELECT ST_TileEnvelope(%(z)s, %(x)s, %(y)s) AS env
        ),
        mvt AS (
          SELECT
            f.flow_class,
            ST_AsMVTGeom(ST_Simplify(f.geom, %(pixel)s), b.env, {TILE_EXTENT}, 64) AS geom
          FROM {EDGE_FLOWS_TABLE} AS f
          CROSS JOIN bounds AS b
          WHERE f.year = %(year)s AND {period}
            AND f.flow_class >= %(min_class)s
            AND f.geom && b.env
        )
        SELECT ST_AsMVT(mvt, 'edge_flows', {TILE_EXTENT}, 'geom') AS tile
        FROM mvt
        WHERE geom IS NOT NULL
    """
    params = {"z": z, "x": x, "y": y, "year": year, "month": month,
              "pixel": pixel, "min_class": edge_min_class(z)}
    return sql, params



def build_perimeter_tile(z: int, x: int, y: int, type_: str) -> tuple[str, dict]:
    """Tuile MVT (couche perimeters, attribut code) des territoires d'une maille, dernier millésime.

    Fond des cartes choroplèthes : le front colorie les polygones avec ses propres données,
    jointes sur le code. Le rôle de l'API ne lit que zone_exposed : vue sur perimeters_agg,
    dont l'index gist sur geom sert toujours. Les géométries sont en 4326 : filtre sur l'enveloppe reprojetée
    (index gist), puis reprojection et simplification au pixel de la tuile.
    """
    pixel = 2 * _MERCATOR_HALF / (2 ** z) / TILE_EXTENT
    sql = f"""
        WITH bounds AS (
          SELECT ST_TileEnvelope(%(z)s, %(x)s, %(y)s) AS env
        ),
        vintage AS (
          SELECT max(year) AS year FROM zone_exposed.observatory_territory_contours WHERE type = %(type)s
        ),
        mvt AS (
          SELECT
            p.code,
            ST_AsMVTGeom(ST_Simplify(ST_Transform(p.geom, 3857), %(pixel)s), b.env, {TILE_EXTENT}, 64) AS geom
          FROM zone_exposed.observatory_territory_contours AS p
          CROSS JOIN bounds AS b
          INNER JOIN vintage AS v ON p.year = v.year
          WHERE p.type = %(type)s
            -- La maille com porte aussi la France entière (XXXXX, 99100) : posée sur les
            -- communes, elle capterait le survol.
            AND p.code NOT IN ('XXXXX', '99100')
            AND p.geom && ST_Transform(b.env, 4326)
        )
        SELECT ST_AsMVT(mvt, 'perimeters', {TILE_EXTENT}, 'geom') AS tile
        FROM mvt
        WHERE geom IS NOT NULL
    """
    return sql, {"z": z, "x": x, "y": y, "type": type_, "pixel": pixel}
