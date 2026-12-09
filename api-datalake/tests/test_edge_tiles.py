from api_datalake.repositories import observatory_aggregated as agg

import pytest

from api_datalake.config import settings

from .test_aggregated import client

URL = "/observatory/edge-flows/8/130/90.mvt"


@pytest.fixture(autouse=True)
def enabled(monkeypatch):
    monkeypatch.setattr(settings, "edge_flows_enabled", True)


def test_low_zooms_keep_only_loaded_edges():
    assert [agg.edge_min_class(z) for z in (0, 5, 6, 7, 8, 9, 10, 14)] == [4, 4, 3, 3, 2, 2, 1, 1]


def test_sql_month_and_year():
    sql, p = agg.build_edge_tile(8, 130, 90, 2026, 10)
    assert "zone_exposed.edge_flows_map" in sql
    assert "f.month = %(month)s" in sql
    assert "ST_TileEnvelope(%(z)s, %(x)s, %(y)s)" in sql
    assert p["min_class"] == 2
    sql, _ = agg.build_edge_tile(8, 130, 90, 2025, None)
    assert "f.month IS NULL" in sql


def test_simplification_is_one_pixel_of_the_tile():
    _, p0 = agg.build_edge_tile(0, 0, 0, 2026, 10)
    _, p1 = agg.build_edge_tile(1, 0, 0, 2026, 10)
    assert round(p0["pixel"], 2) == 9783.94
    assert p1["pixel"] == p0["pixel"] / 2


def test_tile_endpoint_serves_gzipped_mvt():
    r = client([{"tile": b"\x1a\x02ab"}]).get(URL, params={"year": 2026, "month": 10})
    assert r.status_code == 200
    assert r.headers["content-type"] == "application/vnd.mapbox-vector-tile"
    assert r.headers["content-encoding"] == "gzip"
    assert r.content == b"\x1a\x02ab"


def test_empty_tile_is_empty_body():
    r = client([{"tile": None}]).get(URL, params={"year": 2026, "month": 10})
    assert r.status_code == 200
    assert r.content == b""


def test_unpublished_period_is_empty_tile():
    r = client([{"tile": b"x"}]).get(URL, params={"year": 2100, "month": 1})
    assert r.status_code == 200
    assert r.content == b""
    assert r.headers["x-cache"] == "BYPASS"


def test_tile_outside_the_grid_is_404():
    r = client([]).get("/observatory/edge-flows/2/4/0.mvt", params={"year": 2026, "month": 10})
    assert r.status_code == 404


def test_year_is_required():
    assert client([]).get(URL).status_code == 422


def test_disabled_until_dpo_validation(monkeypatch):
    monkeypatch.setattr(settings, "edge_flows_enabled", False)
    r = client([{"tile": b"x"}]).get(URL, params={"year": 2026, "month": 10})
    assert r.status_code == 404


def test_zoom_is_capped_at_14():
    assert client([]).get("/observatory/edge-flows/15/0/0.mvt", params={"year": 2026}).status_code == 422


class FakeRedis:
    def __init__(self):
        self.store = {}

    async def get(self, key):
        return self.store.get(key)

    async def set(self, key, value, ex=None):
        self.store[key] = value


def redis_client(rows, redis):
    from api_datalake.cache import get_redis

    c = client(rows)
    c.app.dependency_overrides[get_redis] = lambda: redis
    return c


def test_empty_tiles_are_not_cached():
    redis = FakeRedis()
    redis_client([{"tile": None}], redis).get(URL, params={"year": 2026, "month": 10})
    assert redis.store == {}


def test_tiles_are_cached_then_served_from_cache():
    redis = FakeRedis()
    c = redis_client([{"tile": b"\x1a\x02ab"}], redis)
    assert c.get(URL, params={"year": 2026, "month": 10}).headers["x-cache"] == "MISS"
    r = c.get(URL, params={"year": 2026, "month": 10})
    assert r.headers["x-cache"] == "HIT"
    assert r.content == b"\x1a\x02ab"
