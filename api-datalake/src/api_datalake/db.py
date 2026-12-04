"""Pool de connexions PostgreSQL (lecture seule sur la base datalake).

Lecture seule imposée côté session via `default_transaction_read_only=on`
(voir `Settings.conninfo`), indépendamment des droits du rôle PG.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from .config import settings

_pool: AsyncConnectionPool | None = None
_partners_pool: AsyncConnectionPool | None = None


def open_pool() -> AsyncConnectionPool:
    global _pool
    if _pool is None:
        _pool = AsyncConnectionPool(
            settings.conninfo(),
            min_size=1,
            max_size=8,
            kwargs={"row_factory": dict_row, "autocommit": True},
            open=False,
        )
    return _pool


def open_partners_pool() -> AsyncConnectionPool | None:
    """Pool du rôle `datalake_partners_ro` ; None si non configuré (routes internes en 503)."""
    global _partners_pool
    if _partners_pool is None and settings.partners_configured:
        _partners_pool = AsyncConnectionPool(
            settings.conninfo(settings.partners_db_user, settings.partners_db_password),
            min_size=1,
            max_size=4,
            kwargs={"row_factory": dict_row, "autocommit": True},
            open=False,
        )
    return _partners_pool


async def close_pool() -> None:
    global _pool, _partners_pool
    if _partners_pool is not None:
        await _partners_pool.close()
        _partners_pool = None
    if _pool is not None:
        await _pool.close()
        _pool = None


@asynccontextmanager
async def connection() -> AsyncIterator:
    """FastAPI dependency : fournit une connexion du pool. Surchargeable en test."""
    pool = open_pool()
    async with pool.connection() as conn:
        yield conn


@asynccontextmanager
async def partners_connection() -> AsyncIterator:
    """Connexion du pool partenaires. Surchargeable en test."""
    pool = open_partners_pool()
    async with pool.connection() as conn:
        yield conn
