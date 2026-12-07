from contextlib import asynccontextmanager
from datetime import date

import pytest
from fastapi.testclient import TestClient
from psycopg.errors import InsufficientPrivilege, QueryCanceled, UndefinedTable

from api_datalake.cache import get_redis
from api_datalake.config import settings
from api_datalake.main import create_app
from api_datalake.routers.internal_partners import get_partners_conn

BY_DAY = "/internal/v1/partners/campaigns/12/by-day"
BY_MONTH = "/internal/v1/partners/campaigns/12/by-month"
DAY_QS = "?from=2026-01-01&to=2026-01-31"
KEY, NEXT = "k-current", "k-next"

DAY_ROWS = [{"start_date": date(2026, 1, 2), "operator_id": 3, "journeys": 5,
             "incented_journeys": 4, "incentive_amount": 120}]
MONTH_ROWS = [{"year": 2026, "month": 1, "operator_id": 3, "journeys": 5,
               "incented_journeys": 4, "incentive_amount": 120}]


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, sql, params):
        if self.conn.error:
            raise self.conn.error
        self.conn.calls.append((sql, params))

    async def fetchall(self):
        return self.conn.rows


class FakeConn:
    def __init__(self, rows, error=None):
        self.rows, self.error, self.calls = rows, error, []

    def cursor(self):
        return FakeCursor(self)


class FakeRedis:
    def __init__(self):
        self.store, self.ttls = {}, {}

    async def get(self, k):
        return self.store.get(k)

    async def set(self, k, v, ex=None):
        self.store[k] = v
        self.ttls[k] = ex


class BrokenRedis:
    async def get(self, k):
        raise ConnectionError("down")

    async def set(self, k, v, ex=None):
        raise ConnectionError("down")


def make_client(rows=(), redis=None, error=None, key=KEY, next_key="", pg=True):
    app = create_app()
    app.state.settings = settings.model_copy(update={
        "datalake_internal_key": key,
        "datalake_internal_key_next": next_key,
        "partners_db_user": "u" if pg else "",
        "partners_db_password": "p" if pg else "",
    })
    conn = FakeConn(list(rows), error)

    @asynccontextmanager
    async def acquire():
        yield conn

    app.dependency_overrides[get_partners_conn] = lambda: acquire
    app.dependency_overrides[get_redis] = lambda: redis
    client = TestClient(app)
    client.conn = conn
    return client


def auth(k=KEY):
    return {"Authorization": f"Bearer {k}"}


@pytest.mark.parametrize("path", [BY_DAY + DAY_QS, BY_MONTH])
def test_503_when_no_key_configured(path):
    c = make_client(key="")
    assert c.get(path, headers=auth("")).status_code == 503
    assert c.get(path).status_code == 503


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer nope"},
                                     {"Authorization": KEY}, {"Authorization": "Basic " + KEY}])
def test_401_bad_or_missing_key(headers):
    c = make_client()
    assert c.get(BY_MONTH, headers=headers).status_code == 401
    assert c.conn.calls == []


def test_current_and_next_keys_accepted():
    c = make_client(MONTH_ROWS, next_key=NEXT)
    assert c.get(BY_MONTH, headers=auth(KEY)).status_code == 200
    assert c.get(BY_MONTH, headers=auth(NEXT)).status_code == 200
    assert c.get(BY_MONTH, headers=auth("other")).status_code == 401


def test_503_when_partners_pool_not_configured():
    app = create_app()
    app.state.settings = settings.model_copy(update={
        "datalake_internal_key": KEY, "partners_db_user": "", "partners_db_password": ""})
    r = TestClient(app).get(BY_MONTH, headers=auth())
    assert r.status_code == 503


def test_health_and_public_do_not_need_partners_config():
    app = create_app()
    app.state.settings = settings.model_copy(update={
        "datalake_internal_key": "", "partners_db_user": ""})
    assert TestClient(app).get("/health").status_code == 200


@pytest.mark.parametrize("qs", [
    "", "?from=2026-01-01", "?to=2026-01-31", "?from=2026-13-01&to=2026-01-31",
    "?from=abc&to=2026-01-31", DAY_QS + "&operator_id=0", DAY_QS + "&operator_id=x",
])
def test_by_day_422(qs):
    assert make_client().get(BY_DAY + qs, headers=auth()).status_code == 422


@pytest.mark.parametrize("qs", [
    "?from=2026-02-01&to=2026-01-31",
    "?from=2025-01-01&to=2026-01-03",
])
def test_by_day_range_422(qs):
    c = make_client(DAY_ROWS)
    assert c.get(BY_DAY + qs, headers=auth()).status_code == 422
    assert c.conn.calls == []


def test_by_day_range_366_days_accepted():
    c = make_client(DAY_ROWS)
    assert c.get(BY_DAY + "?from=2025-01-01&to=2026-01-02", headers=auth()).status_code == 200


@pytest.mark.parametrize("path", [
    "/internal/v1/partners/campaigns/0/by-month",
    "/internal/v1/partners/campaigns/x/by-month",
    BY_MONTH + "?year=abc", BY_MONTH + "?operator_id=-1",
])
def test_by_month_422(path):
    assert make_client().get(path, headers=auth()).status_code == 422


def test_by_day_shape_and_params():
    c = make_client(DAY_ROWS)
    r = c.get(BY_DAY + DAY_QS + "&operator_id=3", headers=auth())
    assert r.status_code == 200
    assert r.json() == [{"start_date": "2026-01-02", "operator_id": 3, "journeys": 5,
                         "incented_journeys": 4, "incentive_amount": 120}]
    sql, params = c.conn.calls[0]
    assert "%s" in sql and "2026" not in sql
    assert params[:3] == (12, date(2026, 1, 1), date(2026, 1, 31))


def test_by_month_shape():
    c = make_client(MONTH_ROWS)
    r = c.get(BY_MONTH + "?year=2026", headers=auth())
    assert r.json() == MONTH_ROWS
    assert c.conn.calls[0][1] == (12, 2026, 2026, None, None)


def test_cache_key_prefixed_no_stale_and_hit():
    redis = FakeRedis()
    c = make_client(MONTH_ROWS, redis=redis)
    assert c.get(BY_MONTH, headers=auth()).json() == MONTH_ROWS
    assert len(redis.store) == 1
    assert all(k.startswith("partners:") for k in redis.store)
    assert not any("stale" in k for k in redis.store)
    c.conn.rows = []
    assert c.get(BY_MONTH, headers=auth()).json() == MONTH_ROWS  # HIT
    assert len(c.conn.calls) == 1


def test_cache_key_depends_on_params():
    redis = FakeRedis()
    c = make_client(MONTH_ROWS, redis=redis)
    c.get(BY_MONTH, headers=auth())
    c.get(BY_MONTH + "?operator_id=3", headers=auth())
    assert len(redis.store) == 2


def test_redis_down_serves_from_db():
    c = make_client(MONTH_ROWS, redis=BrokenRedis())
    r = c.get(BY_MONTH, headers=auth())
    assert r.status_code == 200 and r.json() == MONTH_ROWS


def test_timeout_503_retry_after_without_stale():
    redis = FakeRedis()
    c = make_client(redis=redis, error=QueryCanceled("timeout"))
    r = c.get(BY_MONTH, headers=auth())
    assert r.status_code == 503 and "Retry-After" in r.headers
    assert redis.store == {}


def test_not_in_openapi():
    app = create_app()
    assert not any(p.startswith("/internal") for p in app.openapi()["paths"])


@pytest.mark.parametrize("error", [
    UndefinedTable('relation "app_partners.campaigns_by_month" does not exist'),
    InsufficientPrivilege("permission denied for schema app_partners"),
])
def test_missing_table_or_privilege_503_retry_after(error, caplog):
    redis = FakeRedis()
    c = make_client(redis=redis, error=error)
    with caplog.at_level("ERROR", logger="api_datalake"):
        r = c.get(BY_MONTH, headers=auth())
    assert r.status_code == 503 and "Retry-After" in r.headers
    assert redis.store == {}
    logged = " ".join(rec.getMessage() for rec in caplog.records)
    assert type(error).__name__ in logged and KEY not in logged and "relation" not in logged


def test_public_route_not_affected_by_undefined_table():
    from api_datalake.routers.observatory import get_conn
    from tests.test_stale import FakeConn as PublicConn

    app = create_app()

    @asynccontextmanager
    async def acquire():
        yield PublicConn([], UndefinedTable("boom"))

    app.dependency_overrides[get_conn] = lambda: acquire
    app.dependency_overrides[get_redis] = lambda: None
    c = TestClient(app, raise_server_exceptions=False)
    r = c.get("/observatory/location", params={"code": "75056", "type": "com", "year": 2022, "n": 8})
    assert r.status_code == 500
