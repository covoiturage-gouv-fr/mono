from contextlib import asynccontextmanager

import pytest
from fastapi.testclient import TestClient

from api_datalake.auth import Caller, Issuer, TokenVerifier, require_caller
from api_datalake.main import create_app
from api_datalake.repositories import partners as repo
from api_datalake.routers.partners import get_conn

from .test_access_log import lines, out  # noqa: F401  (fixture out)
from .test_auth import API, API_KEY, API_PUB, _Jwks, token

REGISTRY = Caller(sub="1", role="registry.admin", operator_id=None, territory_id=None)
OPERATOR = Caller(sub="2", role="operator.admin", operator_id=12, territory_id=None)
TERRITORY = Caller(sub="3", role="territory.admin", operator_id=None, territory_id=7)


class FakeCursor:
    def __init__(self, conn):
        self._conn = conn
        self._rows = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, sql, params):
        self._conn.executed.append((sql, params))
        self._rows = self._conn.results.pop(0) if self._conn.results else []

    async def fetchall(self):
        return self._rows

    async def fetchone(self):
        return self._rows[0] if self._rows else None


class FakeConn:
    def __init__(self, results):
        self.results = list(results)
        self.executed = []

    def cursor(self):
        return FakeCursor(self)


def client(caller, results=()):
    app = create_app()
    conn = FakeConn(results)

    def override_conn():
        @asynccontextmanager
        async def _acquire():
            yield conn
        return _acquire

    app.dependency_overrides[get_conn] = override_conn
    if caller is not None:
        app.dependency_overrides[require_caller] = lambda: caller
    return TestClient(app, raise_server_exceptions=False), conn


ROW_MONTH = {"year": 2026, "month": 10, "campaign_id": 1115, "journeys": 3,
             "incented_journeys": 2, "incentive_amount": 150}

ROUTES = [
    "/partners/campaigns/1115/incentive/day",
    "/partners/campaigns/1115/incentive/month",
    "/partners/campaigns/1115/operators/day",
    "/partners/campaigns/1115/operators/month",
]


# --- requêtes : zone exposée seulement, valeurs liées ---


def test_queries_only_read_exposed_zone():
    for sql, _ in (
        repo.build_incentive_query("day", 1, None, {"date": "2026-10-01"}),
        repo.build_incentive_query("month", 1, None, {"year": 2026}),
        repo.build_operators_query("day", 1, 3, {"date": "2026-10-01"}),
        repo.build_operators_query("month", 1, 3, {"year": None}),
        (repo.CAMPAIGN_IN_TERRITORY_SQL, {}),
    ):
        assert "zone_exposed." in sql
        for zone in ("zone_trusted.", "zone_aggregated.", "zone_raw.", "dashboard_stats."):
            assert zone not in sql


def test_operator_filter_is_bound_only_for_operator_callers():
    sql, params = repo.build_incentive_query("month", 1115, 12, {"year": None})
    assert "operator_id = %(operator_id)s" in sql
    assert params["operator_id"] == 12

    sql, params = repo.build_incentive_query("month", 1115, None, {"year": None})
    assert "operator_id" not in sql
    assert "operator_id" not in params


def test_month_year_filter_is_optional():
    sql, _ = repo.build_incentive_query("month", 1115, None, {"year": None})
    assert "year = %(year)s" not in sql
    sql, params = repo.build_incentive_query("month", 1115, None, {"year": 2026})
    assert "year = %(year)s" in sql
    assert params["year"] == 2026


def test_day_reads_two_months_up_to_the_date():
    sql, params = repo.build_incentive_query("day", 1115, None, {"date": "2026-10-15"})
    assert "start_date BETWEEN %(date)s::date - INTERVAL '2 months' AND %(date)s::date" in sql
    assert params["date"] == "2026-10-15"


# --- routes ---


@pytest.mark.parametrize("path", ROUTES)
def test_requires_a_token(path):
    app = create_app()
    app.state.verifier = TokenVerifier([])
    resp = TestClient(app).get(path)
    assert resp.status_code == 401
    assert resp.headers["www-authenticate"] == "Bearer"


def test_registry_reads_without_scope_check():
    c, conn = client(REGISTRY, results=[[ROW_MONTH]])
    resp = c.get("/partners/campaigns/1115/incentive/month")
    assert resp.status_code == 200
    assert resp.json() == [ROW_MONTH]
    assert resp.headers["cache-control"] == "no-store"
    assert len(conn.executed) == 1


def test_operator_sees_only_its_rows():
    c, conn = client(OPERATOR, results=[[ROW_MONTH]])
    assert c.get("/partners/campaigns/1115/operators/month?year=2026").status_code == 200
    _, params = conn.executed[0]
    assert params["operator_id"] == 12
    assert params["year"] == 2026


def test_territory_reads_its_own_campaign():
    c, conn = client(TERRITORY, results=[[{"one": 1}], [ROW_MONTH]])
    assert c.get("/partners/campaigns/1115/incentive/month").status_code == 200
    sql, params = conn.executed[0]
    assert sql == repo.CAMPAIGN_IN_TERRITORY_SQL
    assert params == {"campaign_id": 1115, "territory_id": 7}


@pytest.mark.parametrize("path", ROUTES)
def test_territory_gets_404_on_another_territory_campaign(path):
    c, conn = client(TERRITORY, results=[[]])
    assert c.get(path).status_code == 404
    assert len(conn.executed) == 1  # aucune statistique lue


@pytest.mark.parametrize("query", [
    "/partners/campaigns/0/incentive/month",
    "/partners/campaigns/abc/incentive/month",
    "/partners/campaigns/1115/incentive/month?year=1900",
    "/partners/campaigns/1115/incentive/day?date=2026-13-01",
    "/partners/campaigns/1115/incentive/week",
])
def test_invalid_parameters(query):
    c, conn = client(REGISTRY)
    assert c.get(query).status_code in (404, 422)
    assert conn.executed == []


def test_day_defaults_to_today():
    c, conn = client(REGISTRY, results=[[]])
    assert c.get("/partners/campaigns/1115/incentive/day").status_code == 200
    _, params = conn.executed[0]
    assert params["date"]


# --- jeton réel : vérification, puis appelant dans le journal d'accès ---


def test_signed_api_token_reaches_the_route_and_is_logged(out):
    c, conn = client(None, results=[[{"one": 1}], []])
    c.app.state.verifier = TokenVerifier(
        [Issuer(kind="api", issuer=API, audience="api-datalake", jwks=_Jwks(API_PUB))]
    )
    t = token(API_KEY, iss=API, aud="api-datalake", sub="42", name="territory.user:0", territory_id=7)
    resp = c.get("/partners/campaigns/1115/incentive/month", headers={"Authorization": f"Bearer {t}"})
    assert resp.status_code == 200
    assert conn.executed[0][1] == {"campaign_id": 1115, "territory_id": 7}
    entry = lines(out)[-1]
    assert entry["sub"] == "42"
    assert entry["role"] == "territory.user"
    assert t not in out.getvalue()
