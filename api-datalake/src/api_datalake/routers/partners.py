"""Statistiques des campagnes du tableau de bord partenaires (routes authentifiées).

Remplace `/v3/dashboard/{incentive,operators}/{day,month}` de l'API Deno. Mêmes réponses ;
`campaign_id` passe dans le chemin. Pas de cache Redis : les réponses dépendent de l'appelant.
"""

from datetime import date as Date
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Query
from fastapi.responses import JSONResponse

from ..auth import Caller, require_caller
from ..db import connection
from ..repositories import partners as repo

router = APIRouter(prefix="/partners", tags=["partners"])

CampaignId = Annotated[int, Path(gt=0, le=2_147_483_647)]
Year = Annotated[int | None, Query(ge=2019, le=2100)]
Day = Annotated[Date | None, Query()]


def get_conn():
    """Fabrique de connexion, surchargeable en test (voir routers/observatory.py)."""
    return connection


async def _serve(caller: Caller, campaign_id: int, acquire, build, period, args) -> JSONResponse:
    sql, params = build(period, campaign_id, caller.operator_id, args)
    async with acquire() as conn:
        if caller.territory_id is not None and not await repo.campaign_in_territory(
            conn, campaign_id, caller.territory_id
        ):
            # 404 et non 403 : ne pas confirmer l'existence de la campagne d'un autre territoire.
            raise HTTPException(status_code=404)
        rows = await repo.fetch(conn, sql, params)
    return JSONResponse(rows, headers={"Cache-Control": "no-store"})


def _day(date: Date | None) -> dict:
    return {"date": (date or Date.today()).isoformat()}


@router.get("/campaigns/{campaign_id}/incentive/day")
async def incentive_day(campaign_id: CampaignId, date: Day = None,
                        caller: Caller = Depends(require_caller), acquire=Depends(get_conn)):
    return await _serve(caller, campaign_id, acquire, repo.build_incentive_query, "day", _day(date))


@router.get("/campaigns/{campaign_id}/incentive/month")
async def incentive_month(campaign_id: CampaignId, year: Year = None,
                          caller: Caller = Depends(require_caller), acquire=Depends(get_conn)):
    return await _serve(caller, campaign_id, acquire, repo.build_incentive_query, "month", {"year": year})


@router.get("/campaigns/{campaign_id}/operators/day")
async def operators_day(campaign_id: CampaignId, date: Day = None,
                        caller: Caller = Depends(require_caller), acquire=Depends(get_conn)):
    return await _serve(caller, campaign_id, acquire, repo.build_operators_query, "day", _day(date))


@router.get("/campaigns/{campaign_id}/operators/month")
async def operators_month(campaign_id: CampaignId, year: Year = None,
                          caller: Caller = Depends(require_caller), acquire=Depends(get_conn)):
    return await _serve(caller, campaign_id, acquire, repo.build_operators_query, "month", {"year": year})
