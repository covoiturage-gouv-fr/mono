"""Endpoints publics de l'observatoire."""

import gzip
import logging
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Response
from psycopg.errors import QueryCanceled

from ..cache import (
    build_cache_key,
    build_stale_key,
    cache_get,
    cache_set,
    get_redis,
    gzip_payload,
    publication_version,
)
from ..config import settings
from ..db import connection
from ..errors import unavailable_response
from ..helpers import check_code_param, check_observe_param, check_territory_param
from ..period import is_published, last_record_cutoff, published_until
from ..repositories import observatory as repo
from ..repositories import observatory_aggregated as agg

logger = logging.getLogger("api_datalake")

router = APIRouter(prefix="/observatory", tags=["observatory"])

Direction = Literal["from", "to", "both"]
Role = Literal["driver", "passenger", "any"]


def get_conn():
    """Fournit l'« acquéreur » de connexion (la fabrique `connection`), pas une
    connexion ouverte.

    Sur cache HIT, `acquire()` n'est jamais appelé : aucune connexion du pool n'est
    mobilisée. Sur MISS, la connexion n'est ouverte que le temps de la requête SQL,
    puis relâchée avant le gzip. Surchargeable en test.
    """
    return connection


def _gzip_json(blob: bytes, cache_state: str) -> Response:
    """Sert un payload déjà gzippé, avec les en-têtes de cache."""
    headers = {"Content-Encoding": "gzip", "X-Cache": cache_state}
    if cache_state == "STALE":
        headers["Cache-Control"] = "no-store"
    return Response(content=blob, media_type="application/json", headers=headers)


async def _serve_cached(redis, route: str, params: dict, produce, acquire,
                        ttl: int | None = None) -> Response:
    """Sert `produce(conn)` (données PG) avec cache Redis best-effort.

    La connexion n'est ouverte (`acquire()`) que sur cache MISS, et relâchée dès la
    requête terminée — avant la sérialisation/gzip. Une panne Redis dégrade en
    cache-miss (`X-Cache: BYPASS`), jamais en 500.

    Si la requête dépasse le `statement_timeout`, on sert la copie de secours
    (`X-Cache: STALE`) ou, à défaut, un 503 avec `Retry-After`.

    `ttl` : durée de vie en cache (défaut `cache_ttl_seconds`). Un endpoint à
    espace de clés large (texte libre) passe un TTL plus court.
    """
    cutoff = published_until()
    key = None
    if redis is not None:
        version = await publication_version(redis, cutoff)
        key = build_cache_key(version, route, params)

    hit, ok = await cache_get(redis, key)
    if hit is not None:
        return _gzip_json(hit, "HIT")

    stale_key = build_stale_key(cutoff, route, params) if redis is not None else None
    try:
        async with acquire() as conn:
            data = await produce(conn)
    except QueryCanceled:
        stale, _ = await cache_get(redis, stale_key)
        if stale is None:
            return unavailable_response(route)
        logger.warning("statement timeout on %s, served stale", route)
        return _gzip_json(stale, "STALE")
    blob = gzip_payload(data)
    if ok:
        await cache_set(redis, key, blob,
                        ttl if ttl is not None else settings.cache_ttl_seconds)
        if ttl is None:
            await cache_set(redis, stale_key, blob, settings.cache_stale_ttl_seconds)
    return _gzip_json(blob, "MISS" if ok else "BYPASS")


UNTIL_PATTERN = r"^20\d{2}-(0[1-9]|1[0-2])$"


def _until_ym(until: str | None) -> int | None:
    """year * 12 + month du mois `until` (YYYY-MM), plafonné au dernier mois publié."""
    if until is None:
        return None
    year, month = map(int, until.split("-"))
    published = _published_max_ym()
    return year * 12 + month if published is None else min(year * 12 + month, published)


@router.get("/last-record")
async def last_record(
    code: str = Query(...),
    type: str = Query("com"),
    acquire=Depends(get_conn),
):
    """Dernier mois disponible pour un territoire, borné par le cutoff de publication."""
    check_code_param(code)
    cutoff = last_record_cutoff(published_until())
    max_ym = cutoff[0] * 100 + cutoff[1] if cutoff else None
    async with acquire() as conn:
        return await repo.get_last_record(conn, type, code, max_ym)


@router.get("/location")
async def location(
    code: str = Query(...),
    type: str = Query("com"),
    year: int = Query(..., ge=2015, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    trimester: int | None = Query(None, ge=1, le=4),
    semester: int | None = Query(None, ge=1, le=2),
    n: int = Query(5, ge=0, le=8),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Heatmap de densité (H3) d'un territoire. Binning en SQL, réponse gzip cachée."""
    check_code_param(code)
    # Fenêtre de publication : période non publiée -> heatmap vide.
    if not is_published(published_until(), year, month, trimester, semester):
        return _gzip_json(gzip_payload([]), "BYPASS")

    # `type` normalisé (allowlist) dans la clé pour éviter des entrées dupliquées
    # (type=com et type=inconnu -> même résultat via le fallback).
    params = {"code": code, "type": check_territory_param(type), "year": year,
              "month": month, "trimester": trimester, "semester": semester, "n": n}
    return await _serve_cached(
        redis, "/observatory/location", params,
        lambda conn: repo.get_location(conn, type, code, year, n, month, trimester, semester),
        acquire,
    )


@router.get("/campaigns")
async def campaigns(
    type: str | None = Query(None),
    code: str | None = Query(None),
    year: int | None = Query(None, ge=2015, le=2100),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Campagnes d'incitation (avec géométrie du territoire). Réponse gzip cachée."""
    if code is not None:
        check_code_param(code)
    params = {"type": check_territory_param(type) if type is not None else None,
              "code": code, "year": year}
    return await _serve_cached(
        redis, "/observatory/campaigns", params,
        lambda conn: repo.get_campaigns(conn, type, code, year),
        acquire,
    )


@router.get("/territories/search")
async def territories_search(
    q: str = Query(..., min_length=1, max_length=64),
    limit: int = Query(20, ge=1, le=50),
    year: int | None = Query(None, ge=2015, le=2100),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Autocomplete de sélection de territoire (remplace l'index Meilisearch `geo`).

    Recherche de libellé insensible aux accents et à la casse, tolérante aux fautes
    de frappe (>= 3 caractères). Sert aussi la résolution exacte d'un `id`
    (`territory_type`, casse préservée). `year` cible un millésime ; par défaut le
    dernier disponible. Réponse gzip cachée.
    """
    q = q.strip()
    if not q:
        return _gzip_json(gzip_payload([]), "BYPASS")
    params = {"q": q, "limit": limit, "year": year}
    return await _serve_cached(
        redis, "/observatory/territories/search", params,
        lambda conn: repo.search_territories(conn, q, limit, year),
        acquire,
        # espace de clés large (texte libre) -> TTL court, on ne veut pas garder
        # 24 h chaque terme tapé une seule fois.
        ttl=settings.search_cache_ttl_seconds,
    )


# --------------------------------------------------------------------------- #
# Endpoints agrégés (flux, occupation, distribution, incentive, keyfigures, infra)
# Tous : GET public, réponse gzip cachée. Détail des requêtes dans
# repositories/observatory_aggregated.py.
# --------------------------------------------------------------------------- #


def _serve_rows(redis, route: str, params: dict, sql: str, sql_params: dict, acquire):
    return _serve_cached(redis, route, params,
                         lambda conn: agg.fetch(conn, sql, sql_params), acquire)


@router.get("/flux")
async def flux(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    observe: str = Query(...),
    year: int = Query(..., ge=2020, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    trimester: int | None = Query(None, ge=1, le=4),
    semester: int | None = Query(None, ge=1, le=2),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Flux OD entre territoires."""
    check_code_param(code)
    sql, sp = agg.build_flux(type, observe, code, year, month, trimester, semester)
    params = {"code": code, "type": check_territory_param(type),
              "observe": check_observe_param(observe), "year": year,
              "month": month, "trimester": trimester, "semester": semester}
    return await _serve_rows(redis, "/observatory/flux", params, sql, sp, acquire)


@router.get("/best-flux")
async def best_flux(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    year: int = Query(..., ge=2020, le=2100),
    limit: int = Query(10, ge=5, le=100),
    month: int | None = Query(None, ge=1, le=12),
    trimester: int | None = Query(None, ge=1, le=4),
    semester: int | None = Query(None, ge=1, le=2),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Meilleurs flux d'un territoire (top N par trajets)."""
    check_code_param(code)
    sql, sp = agg.build_best_flux(type, code, year, limit, month, trimester, semester)
    params = {"code": code, "type": check_territory_param(type), "year": year,
              "limit": limit, "month": month, "trimester": trimester, "semester": semester}
    return await _serve_rows(redis, "/observatory/best-flux", params, sql, sp, acquire)


@router.get("/evol-flux")
async def evol_flux(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    indic: str = Query(..., min_length=1, max_length=32),
    past: int = Query(2, ge=1, le=5),
    month: int | None = Query(None, ge=1, le=12),
    trimester: int | None = Query(None, ge=1, le=4),
    semester: int | None = Query(None, ge=1, le=2),
    until: str | None = Query(None, pattern=UNTIL_PATTERN),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Évolution temporelle d'un indicateur de flux, arrêtée au mois `until`
    (YYYY-MM, grain mois) sans dépasser la publication."""
    check_code_param(code)
    # Borne effective (grain mois, plafonnée) : la clé de cache aussi, sinon un mois futur en crée une par valeur.
    until_ym = _until_ym(until) if month is not None else None
    sql, sp = agg.build_evol_flux(type, code, indic, past, month, trimester, semester, until_ym)
    params = {"code": code, "type": check_territory_param(type),
              "indic": agg.normalize_flux_indic(indic),
              "past": past, "month": month, "trimester": trimester, "semester": semester,
              "until_ym": until_ym}
    return await _serve_rows(redis, "/observatory/evol-flux", params, sql, sp, acquire)


@router.get("/incentive")
async def incentive(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    year: int = Query(..., ge=2020, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    trimester: int | None = Query(None, ge=1, le=4),
    semester: int | None = Query(None, ge=1, le=2),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Répartition des incitations par territoire."""
    check_code_param(code)
    sql, sp = agg.build_incentive(type, code, year, month, trimester, semester)
    params = {"code": code, "type": check_territory_param(type), "year": year,
              "month": month, "trimester": trimester, "semester": semester}
    return await _serve_rows(redis, "/observatory/incentive", params, sql, sp, acquire)


@router.get("/occupation")
async def occupation(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    observe: str = Query(...),
    year: int = Query(..., ge=2020, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    trimester: int | None = Query(None, ge=1, le=4),
    semester: int | None = Query(None, ge=1, le=2),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Taux d'occupation par territoire (avec géométrie)."""
    check_code_param(code)
    sql, sp = agg.build_occupation(type, observe, code, year, month, trimester, semester)
    params = {"code": code, "type": check_territory_param(type),
              "observe": check_observe_param(observe), "year": year,
              "month": month, "trimester": trimester, "semester": semester}
    return await _serve_rows(redis, "/observatory/occupation", params, sql, sp, acquire)


@router.get("/best-territories")
async def best_territories(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    observe: str = Query(...),
    year: int = Query(..., ge=2020, le=2100),
    limit: int = Query(10, ge=5, le=100),
    month: int | None = Query(None, ge=1, le=12),
    trimester: int | None = Query(None, ge=1, le=4),
    semester: int | None = Query(None, ge=1, le=2),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Meilleurs territoires par nombre de trajets."""
    check_code_param(code)
    sql, sp = agg.build_best_territories(type, observe, code, year, limit,
                                         month, trimester, semester)
    params = {"code": code, "type": check_territory_param(type),
              "observe": check_observe_param(observe), "year": year, "limit": limit,
              "month": month, "trimester": trimester, "semester": semester}
    return await _serve_rows(redis, "/observatory/best-territories", params, sql, sp, acquire)


@router.get("/evol-occupation")
async def evol_occupation(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    indic: str = Query(..., min_length=1, max_length=32),
    past: int = Query(2, ge=1, le=5),
    month: int | None = Query(None, ge=1, le=12),
    trimester: int | None = Query(None, ge=1, le=4),
    semester: int | None = Query(None, ge=1, le=2),
    until: str | None = Query(None, pattern=UNTIL_PATTERN),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Évolution temporelle d'un indicateur d'occupation, arrêtée au mois `until`
    (YYYY-MM, grain mois) sans dépasser la publication."""
    check_code_param(code)
    # Borne effective (grain mois, plafonnée) : la clé de cache aussi, sinon un mois futur en crée une par valeur.
    until_ym = _until_ym(until) if month is not None else None
    sql, sp = agg.build_evol_occupation(type, code, indic, past, month, trimester, semester, until_ym)
    params = {"code": code, "type": check_territory_param(type),
              "indic": agg.normalize_occupation_indic(indic),
              "past": past, "month": month, "trimester": trimester, "semester": semester,
              "until_ym": until_ym}
    return await _serve_rows(redis, "/observatory/evol-occupation", params, sql, sp, acquire)


@router.get("/journeys-by-hours")
async def journeys_by_hours(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    year: int = Query(..., ge=2020, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    trimester: int | None = Query(None, ge=1, le=4),
    semester: int | None = Query(None, ge=1, le=2),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Distribution horaire des trajets (toutes directions)."""
    check_code_param(code)
    sql, sp = agg.build_journeys_by_hours(type, code, year, month, trimester, semester)
    params = {"code": code, "type": check_territory_param(type), "year": year,
              "month": month, "trimester": trimester, "semester": semester}
    return await _serve_rows(redis, "/observatory/journeys-by-hours", params, sql, sp, acquire)


@router.get("/journeys-by-distances")
async def journeys_by_distances(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    year: int = Query(..., ge=2020, le=2100),
    direction: Direction = Query(...),
    month: int | None = Query(None, ge=1, le=12),
    trimester: int | None = Query(None, ge=1, le=4),
    semester: int | None = Query(None, ge=1, le=2),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Distribution kilométrique des trajets (direction requise)."""
    check_code_param(code)
    sql, sp = agg.build_journeys_by_distances(type, code, year, direction,
                                              month, trimester, semester)
    params = {"code": code, "type": check_territory_param(type), "year": year,
              "direction": direction, "month": month,
              "trimester": trimester, "semester": semester}
    return await _serve_rows(redis, "/observatory/journeys-by-distances", params, sql, sp, acquire)


@router.get("/keyfigures")
async def keyfigures(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    year: int = Query(..., ge=2020, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    trimester: int | None = Query(None, ge=1, le=4),
    semester: int | None = Query(None, ge=1, le=2),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Chiffres clés d'un territoire (recomposition ; direction both)."""
    check_code_param(code)
    sql, sp = agg.build_keyfigures(type, code, year, month, trimester, semester)
    params = {"code": code, "type": check_territory_param(type), "year": year,
              "month": month, "trimester": trimester, "semester": semester}
    return await _serve_rows(redis, "/observatory/keyfigures", params, sql, sp, acquire)


def _published_max_ym() -> int | None:
    """year * 12 + month du dernier mois publié, ou None sans cutoff."""
    cutoff = last_record_cutoff(published_until())
    return cutoff[0] * 12 + cutoff[1] if cutoff else None


@router.get("/behaviour")
async def behaviour(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    year: int = Query(..., ge=2020, le=2100),
    month: int = Query(..., ge=1, le=12),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Indicateurs usager du mois (vue Comportements), une ligne par rôle."""
    check_code_param(code)
    if not is_published(published_until(), year, month):
        return _gzip_json(gzip_payload([]), "BYPASS")
    sql, sp = agg.build_behaviour(type, code, year, month)
    params = {"code": code, "type": check_territory_param(type), "year": year, "month": month}
    return await _serve_rows(redis, "/observatory/behaviour", params, sql, sp, acquire)


@router.get("/evol-behaviour")
async def evol_behaviour(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    role: Role = Query("any"),
    past: int = Query(2, ge=1, le=5),
    year: int | None = Query(None, ge=2020, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Série mensuelle des indicateurs usager (rétention, réguliers…) d'un rôle,
    arrêtée au mois choisi (year, month) ou au dernier mois publié."""
    check_code_param(code)
    if (year is None) != (month is None):
        raise HTTPException(422, "year et month vont ensemble")
    until_ym = year * 12 + month if year is not None and month is not None else None
    sql, sp = agg.build_evol_behaviour(type, code, role, past, _published_max_ym(), until_ym)
    params = {"code": code, "type": check_territory_param(type), "role": role, "past": past,
              "year": year, "month": month}
    return await _serve_rows(redis, "/observatory/evol-behaviour", params, sql, sp, acquire)


@router.get("/cohorts")
async def cohorts(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    year: int = Query(..., ge=2020, le=2100),
    month: int = Query(..., ge=1, le=12),
    role: Role = Query("any"),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Cohortes des 12 mois avant le mois choisi (EPCI et au-delà), k = 1, 3, 6, 12."""
    check_code_param(code)
    sql, sp = agg.build_cohorts(type, code, role, year, month, _published_max_ym())
    params = {"code": code, "type": check_territory_param(type), "role": role,
              "year": year, "month": month}
    return await _serve_rows(redis, "/observatory/cohorts", params, sql, sp, acquire)


@router.get("/territory")
async def territory(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Libellé, population, surface et parents (EPCI, AOM, département, région,
    pays) d'un territoire, au dernier millésime. 404 si le territoire est inconnu."""
    check_code_param(code)
    type_ = check_territory_param(type)
    sql, sp = agg.build_territory(type_, code)

    async def produce(conn):
        found = agg.summarize_territory(type_, code, await agg.fetch(conn, sql, sp))
        if found is None:
            raise HTTPException(404, "territoire inconnu")
        return found

    return await _serve_cached(redis, "/observatory/territory", {"code": code, "type": type_},
                               produce, acquire)


@router.get("/compare")
async def compare(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    year: int = Query(..., ge=2020, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    trimester: int | None = Query(None, ge=1, le=4),
    semester: int | None = Query(None, ge=1, le=2),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Territoire et ses références (EPCI, AOM plus peuplée que l'EPCI, département,
    région, France selon l'échelon) : population, chiffres clés de la période et,
    au mois, indicateurs usagers tous rôles. 404 si le territoire est inconnu."""
    check_code_param(code)
    # Jusqu'à 12 requêtes par appel : une période non publiée n'en lance aucune.
    if not is_published(published_until(), year, month, trimester, semester):
        return _gzip_json(gzip_payload([]), "BYPASS")
    type_ = check_territory_param(type)

    async def produce(conn):
        rows = await agg.fetch(conn, *agg.build_territory(type_, code))
        own = agg.summarize_territory(type_, code, rows)
        if own is None:
            raise HTTPException(404, "territoire inconnu")
        candidates = agg.reference_candidates(code, rows)
        # L'EPCI d'une commune sert de seuil à son AOM, même hors des références.
        levels = set(agg.COMPARE_REFERENCES[type_]) | ({"epci"} if type_ == "com" else set())
        wanted = {lv: candidates[lv]["code"] for lv in levels if lv in candidates}
        pops = {}
        if wanted:
            pops = {(r["level"], r["code"]): r["pop"]
                    for r in await agg.fetch(conn, *agg.build_population(wanted))}
        entries = [{"type": type_, "code": code, "libelle": own["libelle"],
                    "label": "Territoire", "pop": own["pop"]}]
        entries += agg.compare_references(type_, code, rows, pops)
        for e in entries:
            kf = await agg.fetch(conn, *agg.build_keyfigures(
                e["type"], e["code"], year, month, trimester, semester))
            e["keyfigures"] = kf[0] if kf else None
            e["behaviour"] = None
            if month:
                b = await agg.fetch(conn, *agg.build_behaviour(e["type"], e["code"], year, month))
                e["behaviour"] = next((r for r in b if r.get("role") == "any"), None)
        mobpro = await agg.fetch(conn, *agg.build_mobpro([(e["type"], e["code"]) for e in entries]))
        agg.attach_mobpro(entries, mobpro)
        return entries

    params = {"code": code, "type": type_, "year": year,
              "month": month, "trimester": trimester, "semester": semester}
    return await _serve_cached(redis, "/observatory/compare", params, produce, acquire)


@router.get("/territory/contour")
async def territory_contour(
    code: str = Query(..., min_length=1, max_length=15),
    type: str = Query(...),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Contour GeoJSON d'un territoire au dernier millésime. 404 si le territoire est inconnu."""
    check_code_param(code)
    type_ = check_territory_param(type)
    sql, sp = agg.build_territory_contour(type_, code)

    async def produce(conn):
        rows = await agg.fetch(conn, sql, sp)
        if not rows or rows[0]["geom"] is None:
            raise HTTPException(404, "territoire inconnu")
        return rows[0]["geom"]

    return await _serve_cached(redis, "/observatory/territory/contour", {"code": code, "type": type_},
                               produce, acquire)


@router.get("/aires-covoiturage")
async def aires_covoiturage(
    type: str = Query("com"),
    code: str | None = Query(None, min_length=1, max_length=15),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Aires de covoiturage ouvertes (optionnellement filtrées par territoire)."""
    if code is not None:
        check_code_param(code)
    sql, sp = agg.build_aires_covoiturage(type, code)
    params = {"type": check_territory_param(type), "code": code}
    return await _serve_rows(redis, "/observatory/aires-covoiturage", params, sql, sp, acquire)


@router.get("/control")
async def control(acquire=Depends(get_conn), redis=Depends(get_redis)):
    """Contrôle des trajets au national, par année complète publiée (rubrique Données & méthode)."""
    sql, sp = agg.build_control(_published_max_ym())
    return await _serve_rows(redis, "/observatory/control", {}, sql, sp, acquire)


MVT_MEDIA_TYPE = "application/vnd.mapbox-vector-tile"


def _gzip_tile(blob: bytes, cache_state: str) -> Response:
    headers = {"Content-Encoding": "gzip", "Vary": "Accept-Encoding", "X-Cache": cache_state,
               "Cache-Control": "public, max-age=3600"}
    return Response(content=blob, media_type=MVT_MEDIA_TYPE, headers=headers)


@router.get("/edge-flows/{z}/{x}/{y}.mvt")
async def edge_flows_tile(
    z: int = Path(..., ge=0, le=14),
    x: int = Path(..., ge=0),
    y: int = Path(..., ge=0),
    year: int = Query(..., ge=2020, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Tuile vectorielle de la carte des flux par tronçon (sens cumulés).

    Zoom plafonné à 14 : le client sur-zoome au-delà.
    """
    if x >= 2 ** z or y >= 2 ** z:
        raise HTTPException(status_code=404, detail="tuile hors grille")
    # Tuile vide plutôt qu'une erreur : la carte reste affichable.
    if not is_published(published_until(), year, month):
        return _gzip_tile(gzip.compress(b""), "BYPASS")

    sql, sp = agg.build_edge_tile(z, x, y, year, month)
    params = {"z": z, "x": x, "y": y, "year": year, "month": month}
    return await _serve_tile(redis, "/observatory/edge-flows", params, sql, sp, acquire)


@router.get("/perimeters/{z}/{x}/{y}.mvt")
async def perimeters_tile(
    z: int = Path(..., ge=0, le=14),
    x: int = Path(..., ge=0),
    y: int = Path(..., ge=0),
    type: Literal["com", "epci", "aom", "dep", "reg"] = Query(...),
    acquire=Depends(get_conn),
    redis=Depends(get_redis),
):
    """Tuile vectorielle des territoires d'une maille (couche perimeters, attribut code).

    Fond des choroplèthes de l'observatoire, colorié côté client.
    """
    if x >= 2 ** z or y >= 2 ** z:
        raise HTTPException(status_code=404, detail="tuile hors grille")
    sql, sp = agg.build_perimeter_tile(z, x, y, type)
    params = {"z": z, "x": x, "y": y, "type": type}
    return await _serve_tile(redis, "/observatory/perimeters", params, sql, sp, acquire)


async def _serve_tile(redis, route: str, params: dict, sql: str, sp: dict, acquire) -> Response:
    key = None
    if redis is not None:
        key = build_cache_key(await publication_version(redis, published_until()), route, params)
    hit, ok = await cache_get(redis, key)
    if hit is not None:
        return _gzip_tile(hit, "HIT")
    try:
        async with acquire() as conn:
            rows = await agg.fetch(conn, sql, sp)
    except QueryCanceled:
        return unavailable_response(route)
    tile = rows[0]["tile"] if rows and rows[0]["tile"] is not None else b""
    blob = gzip.compress(bytes(tile), compresslevel=3)
    # Tuiles vides (mer, étranger) hors cache : leur énumération remplirait Redis.
    if ok and tile:
        await cache_set(redis, key, blob, settings.cache_ttl_seconds)
    return _gzip_tile(blob, "MISS" if ok else "BYPASS")
