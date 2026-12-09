"""Routes internes de l'espace partenaire (appelées par l'API Deno, jamais exposées)."""

import hmac
import json
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from datetime import date
from typing import Any

from psycopg.errors import InsufficientPrivilege, UndefinedTable
from fastapi import APIRouter, Depends, Header, HTTPException, Path, Query, Request
from starlette.responses import Response

from ..cache import build_partners_key, cache_get, cache_set, get_redis, publication_version
from ..period import published_until
from ..config import Settings
from ..errors import unavailable_not_ready_response
from ..db import partners_connection
from ..repositories import partners as repo

# Données sous secret des affaires : TTL court, pas de copie STALE.
_PARTNERS_TTL = 3600
_MAX_DAYS = 366

Acquire = Callable[[], AbstractAsyncContextManager[Any]]


def get_settings(request: Request) -> Settings:
    return request.app.state.settings


def require_internal_key(
    request: Request,
    authorization: str | None = Header(None),
    settings: Settings = Depends(get_settings),
) -> None:
    keys = settings.internal_keys
    if not keys:
        # Échec fermé : sans clé configurée, jamais d'accès.
        raise HTTPException(status_code=503, detail="internal routes disabled")
    scheme, _, token = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not any(
        hmac.compare_digest(token.encode(), k.encode()) for k in keys
    ):
        raise HTTPException(status_code=401, detail="unauthorized")
    request.state.sub = "api"
    request.state.role = "internal"


router = APIRouter(
    prefix="/internal/v1/partners",
    dependencies=[Depends(require_internal_key)],
    include_in_schema=False,
)


def get_partners_conn(settings: Settings = Depends(get_settings)) -> Acquire:
    """Acquéreur de connexion du pool partenaires ; 503 s'il n'est pas configuré."""
    if not settings.partners_configured:
        raise HTTPException(status_code=503, detail="partners database not configured")
    return partners_connection


async def _serve(
    redis: Any,
    settings: Settings,
    route: str,
    params: dict[str, Any],
    produce: Callable[[Any], Awaitable[list[dict[str, Any]]]],
    acquire: Acquire,
) -> Response:
    key = None
    if redis is not None:
        version = await publication_version(redis, published_until())
        key = build_partners_key(version, route, params)
    blob, ok = await cache_get(redis, key)
    if blob is None:
        try:
            async with acquire() as conn:
                rows = await produce(conn)
        except (UndefinedTable, InsufficientPrivilege) as exc:
            # Tables dbt ou droits pas encore posés : indisponibilité opérationnelle.
            return unavailable_not_ready_response(route, exc)
        blob = json.dumps(rows, separators=(",", ":"), default=str).encode()
        if ok:
            await cache_set(redis, key, blob, _PARTNERS_TTL)
    return Response(content=blob, media_type="application/json",
                    headers={"Cache-Control": "no-store"})


@router.get("/campaigns/{campaign_id}/by-day")
async def campaigns_by_day(
    campaign_id: int = Path(..., ge=1),
    from_: date = Query(..., alias="from"),
    to: date = Query(...),
    operator_id: int | None = Query(None, ge=1),
    acquire: Acquire = Depends(get_partners_conn),
    redis: Any = Depends(get_redis),
    settings: Settings = Depends(get_settings),
):
    if to < from_ or (to - from_).days > _MAX_DAYS:
        raise HTTPException(status_code=422, detail=f"from/to: plage de {_MAX_DAYS} jours max")
    params = {"campaign_id": campaign_id, "from": from_.isoformat(),
              "to": to.isoformat(), "operator_id": operator_id}

    async def produce(conn: Any) -> list[dict[str, Any]]:
        rows = await repo.by_day(conn, campaign_id, from_, to, operator_id)
        return [{**r, "start_date": r["start_date"].isoformat()} for r in rows]

    return await _serve(redis, settings, "/internal/v1/partners/by-day", params, produce, acquire)


@router.get("/campaigns/{campaign_id}/by-month")
async def campaigns_by_month(
    campaign_id: int = Path(..., ge=1),
    year: int | None = Query(None, ge=2000, le=2100),
    operator_id: int | None = Query(None, ge=1),
    acquire: Acquire = Depends(get_partners_conn),
    redis: Any = Depends(get_redis),
    settings: Settings = Depends(get_settings),
):
    params = {"campaign_id": campaign_id, "year": year, "operator_id": operator_id}

    async def produce(conn: Any) -> list[dict[str, Any]]:
        return await repo.by_month(conn, campaign_id, year, operator_id)

    return await _serve(redis, settings, "/internal/v1/partners/by-month", params, produce, acquire)
