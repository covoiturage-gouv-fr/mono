"""Réponse commune quand une requête SQL dépasse le `statement_timeout`."""

import logging

from starlette.responses import JSONResponse

logger = logging.getLogger("api_datalake")


def unavailable_response(route: str) -> JSONResponse:
    logger.warning("statement timeout on %s, served 503", route)
    return JSONResponse(
        {"detail": "service temporarily unavailable"},
        status_code=503,
        headers={"Retry-After": "120"},
    )


def unavailable_not_ready_response(route: str, exc: Exception) -> JSONResponse:
    # Classe seule : ni le SQL ni la clé ne sortent dans le journal.
    logger.error("partners table not ready on %s (%s), served 503", route, type(exc).__name__)
    return JSONResponse(
        {"detail": "service temporarily unavailable"},
        status_code=503,
        headers={"Retry-After": "120"},
    )
