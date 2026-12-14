from api_datalake.repositories import observatory_aggregated as agg

from .test_aggregated import client
from .test_edge_tiles import FakeRedis, redis_client

URL = "/observatory/perimeters/8/125/89.mvt"


def test_sql_latest_vintage_of_the_mesh():
    sql, p = agg.build_perimeter_tile(8, 125, 89, "epci")
    assert "zone_exposed.observatory_territory_contours" in sql
    assert "zone_trusted" not in sql
    assert "max(year)" in sql
    assert "ST_TileEnvelope(%(z)s, %(x)s, %(y)s)" in sql
    assert "ST_Transform(b.env, 4326)" in sql
    assert p["type"] == "epci"
    assert "NOT IN ('XXXXX', '99100')" in sql
    _, p0 = agg.build_perimeter_tile(0, 0, 0, "com")
    assert round(p0["pixel"], 2) == 9783.94


def test_tile_endpoint_serves_gzipped_mvt():
    r = client([{"tile": b"\x1a\x02ab"}]).get(URL, params={"type": "com"})
    assert r.status_code == 200
    assert r.headers["content-type"] == "application/vnd.mapbox-vector-tile"
    assert r.headers["content-encoding"] == "gzip"
    assert r.content == b"\x1a\x02ab"


def test_unknown_mesh_is_422():
    assert client([]).get(URL, params={"type": "country"}).status_code == 422
    assert client([]).get(URL).status_code == 422


def test_tile_outside_the_grid_is_404():
    assert client([]).get("/observatory/perimeters/2/4/0.mvt", params={"type": "com"}).status_code == 404


def test_tiles_are_cached_and_empty_ones_are_not():
    redis = FakeRedis()
    redis_client([{"tile": None}], redis).get(URL, params={"type": "com"})
    assert redis.store == {}
    c = redis_client([{"tile": b"\x1a\x02ab"}], redis)
    assert c.get(URL, params={"type": "com"}).headers["x-cache"] == "MISS"
    assert c.get(URL, params={"type": "com"}).headers["x-cache"] == "HIT"
