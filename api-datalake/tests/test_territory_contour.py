from api_datalake.repositories import observatory_aggregated as agg

from .test_aggregated import client

SQUARE = {"type": "MultiPolygon", "coordinates": [[[[5.0, 45.0], [5.1, 45.0], [5.1, 45.1], [5.0, 45.0]]]]}


def test_sql_reads_latest_vintage_of_exposed_contours():
    sql, p = agg.build_territory_contour("epci", "200040715")
    assert "zone_exposed.observatory_territory_contours" in sql
    assert "ORDER BY year DESC" in sql
    assert p["type"] == "epci" and p["code"] == "200040715"


def test_sql_keeps_custom_type():
    _, p = agg.build_territory_contour("custom", "abc")
    assert p["type"] == "custom"


def test_contour_endpoint_returns_geometry():
    r = client([{"geom": SQUARE}]).get("/observatory/territory/contour", params={"code": "38185", "type": "com"})
    assert r.status_code == 200
    assert r.json() == SQUARE


def test_contour_endpoint_unknown_is_404():
    r = client([]).get("/observatory/territory/contour", params={"code": "99999", "type": "com"})
    assert r.status_code == 404
