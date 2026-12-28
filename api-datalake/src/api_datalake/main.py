"""Application FastAPI `api-datalake` : API de lecture de l'observatoire public."""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from psycopg.errors import QueryCanceled
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import JSONResponse, PlainTextResponse

from .access_log import AccessLogMiddleware
from .cache import close_redis, open_redis
from .config import settings
from .db import close_pool, open_partners_pool, open_pool
from .errors import unavailable_response
from .routers import internal_partners, observatory

logger = logging.getLogger("api_datalake")

# Toujours servies en maintenance : sondes k8s et robots.txt (un 503 fait retenter les robots).
ALWAYS_SERVED_PATHS = {"/health", "/robots.txt"}


class MaintenanceMiddleware(BaseHTTPMiddleware):
    """En maintenance : 503 sauf `ALWAYS_SERVED_PATHS`. Court-circuite avant PG/Redis."""

    async def dispatch(self, request, call_next):
        if request.app.state.settings.maintenance_mode and request.url.path not in ALWAYS_SERVED_PATHS:
            return JSONResponse(
                {"status": "maintenance"},
                status_code=503,
                headers={"Retry-After": "3600"},
            )
        return await call_next(request)


@asynccontextmanager
async def lifespan(app: FastAPI):
    on = app.state.settings.maintenance_mode
    logger.info("maintenance mode: %s", "on" if on else "off")
    # En maintenance : aucune connexion PG/Redis (bascule pendant migration/backfill).
    if not on:
        pool = open_pool()
        await pool.open()
        open_redis()
        partners = open_partners_pool()
        if partners is not None:
            await partners.open()
    yield
    await close_redis()
    await close_pool()


def create_app() -> FastAPI:
    # openapi_url=None coupe /openapi.json ET, par voie de conséquence, /docs et /redoc
    # (les UI dérivent du schéma) : on n'expose pas le schéma sur une API publique.
    app = FastAPI(title="api-datalake", lifespan=lifespan, openapi_url=None)
    app.state.settings = settings  # source de vérité unique, surchargeable en test

    @app.exception_handler(RequestValidationError)
    async def _validation_handler(request, exc):
        # Réponse laconique : ne pas renvoyer la valeur invalide ni la structure du champ.
        # Trace d'observabilité sans la valeur brute (détection de scan/fuzzing).
        logger.info("validation error on %s %s", request.method, request.url.path)
        return JSONResponse({"detail": "invalid request parameters"}, status_code=422)

    @app.exception_handler(QueryCanceled)
    async def _timeout_handler(request, exc):
        return unavailable_response(request.url.path)

    app.add_middleware(MaintenanceMiddleware)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[o.strip() for o in settings.cors_origins.split(",")],
        allow_methods=["GET"],
        allow_headers=["*"],
    )
    # Ajouté en dernier = le plus externe : journalise aussi les 503 de maintenance et le CORS.
    app.add_middleware(AccessLogMiddleware)

    @app.get("/health")
    async def health():
        """Liveness : le process répond. Toujours 200 (y compris en maintenance)."""
        return {"status": "ok"}

    @app.get("/robots.txt", response_class=PlainTextResponse)
    async def robots():
        """Interdit tout le site aux robots."""
        return "User-agent: *\nDisallow: /\n"

    @app.get("/health/ready")
    async def ready():
        """Readiness : le pool PG répond (SELECT 1). 503 si la base est injoignable,
        pour que k8s retire le pod du service. En maintenance, le middleware 503 avant."""
        try:
            async with open_pool().connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute("SELECT 1")
                    await cur.fetchone()
        except Exception:
            logger.exception("readiness check failed")
            return JSONResponse({"status": "unavailable"}, status_code=503)
        return {"status": "ready"}

    # Routes publiques : /observatory/... (pas de préfixe de version d'URL).
    app.include_router(observatory.router)
    # Routes internes (Deno -> datalake) : hors schéma, jamais routées par Envoy.
    app.include_router(internal_partners.router)
    return app


app = create_app()
