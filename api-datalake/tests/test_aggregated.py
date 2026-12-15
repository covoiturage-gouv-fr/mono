import gzip
import json
from contextlib import asynccontextmanager

import pytest
from fastapi.testclient import TestClient

from api_datalake.cache import get_redis
from api_datalake.main import create_app
from api_datalake.observatory_sql import perimeter_in_subquery, resolve_grain
from api_datalake.repositories import observatory_aggregated as agg
from api_datalake.routers.observatory import get_conn

ALL_BUILDERS = [
    ("build_flux", agg.build_flux, ("reg", "reg", "11", 2022, 6, None, None)),
    ("build_best_flux", agg.build_best_flux, ("reg", "11", 2022, 10, None, None, None)),
    ("build_evol_flux", agg.build_evol_flux, ("reg", "11", "journeys", 2, 6, None, None)),
    ("build_incentive", agg.build_incentive, ("reg", "11", 2022, 6, None, None)),
    ("build_occupation", agg.build_occupation, ("reg", "reg", "11", 2022, 6, None, None)),
    ("build_best_territories", agg.build_best_territories, ("reg", "reg", "11", 2022, 10, None, None, None)),
    ("build_evol_occupation", agg.build_evol_occupation, ("reg", "11", "journeys", 2, 6, None, None)),
    ("build_journeys_by_hours", agg.build_journeys_by_hours, ("reg", "11", 2022, 6, None, None)),
    ("build_journeys_by_distances", agg.build_journeys_by_distances, ("reg", "11", 2022, "both", 6, None, None)),
    ("build_keyfigures", agg.build_keyfigures, ("reg", "11", 2022, 6, None, None)),
    ("build_aires_covoiturage", agg.build_aires_covoiturage, ("dep", "33")),
    ("build_behaviour", agg.build_behaviour, ("dep", "38", 2026, 10)),
    ("build_evol_behaviour", agg.build_evol_behaviour, ("dep", "38", "any", 2, None)),
    ("build_cohorts", agg.build_cohorts, ("dep", "38", "any", 2026, 10)),
    ("build_edge_tile", agg.build_edge_tile, (8, 130, 90, 2026, 10)),
    ("build_population", agg.build_population, ({"epci": "200040715", "country": "XXXXX"},)),
    ("build_control", agg.build_control, (2026 * 12 + 11,)),
]


# --- garde-fou architectural : l'API ne lit QUE la zone exposée ---


def test_all_builders_read_only_exposed_zone():
    for name, fn, args in ALL_BUILDERS:
        sql, _ = fn(*args)
        for forbidden in ("zone_trusted.", "zone_raw.", "zone_aggregated."):
            assert forbidden not in sql, f"{name} lit {forbidden}"
        assert "zone_exposed." in sql, f"{name} ne lit pas zone_exposed"


# --- resolve_grain : priorité + renommage trimester -> quarter ---


def test_resolve_grain_priority_and_quarter_rename():
    assert resolve_grain(6, None, None) == ("month", "month", 6)
    assert resolve_grain(None, 2, None) == ("quarter", "quarter", 2)  # trimester -> quarter
    assert resolve_grain(None, None, 1) == ("semester", "semester", 1)
    assert resolve_grain(None, None, None) == ("year", None, None)
    # month l'emporte sur les autres
    assert resolve_grain(6, 2, 1)[0] == "month"


def test_perimeter_subquery_reads_exposed_perimeters():
    sub = perimeter_in_subquery("epci", "reg")
    assert "zone_exposed.observatory_perimeters" in sub
    assert "geo.perimeters" not in sub
    assert "t.epci" in sub and "t.reg = %(code)s" in sub


def test_perimeter_subquery_custom_resolves_member_communes():
    sub = perimeter_in_subquery("epci", "custom")
    assert "zone_exposed.observatory_custom_perimeters" in sub
    assert "t.epci" in sub and "t.com IN" in sub
    assert "t.custom" not in sub


def test_custom_is_a_type_but_not_an_observe_level():
    sql, p = agg.build_flux("custom", "custom", "12", 2022, month=6)
    assert p["observe"] == "com"
    assert "zone_exposed.observatory_custom_perimeters" in sql
    sql, p = agg.build_occupation("custom", "epci", "12", 2022, month=6)
    assert p["observe"] == "epci"
    assert "zone_exposed.observatory_custom_perimeters" in sql


def test_aires_custom_filters_on_member_communes():
    sql, p = agg.build_aires_covoiturage("custom", "12")
    assert "zone_exposed.observatory_custom_perimeters" in sql
    assert "custom =" not in sql
    assert p == {"code": "12"}


# --- structure des requêtes (grain + filtres clés) ---


def test_flux_uses_od_table_and_kanon_filter():
    sql, p = agg.build_flux("reg", "reg", "11", 2022, month=6)
    assert "zone_exposed.od_month" in sql
    assert "(distance / journeys) <= 80" in sql
    assert "territory_1 <> territory_2" in sql
    assert "type = %(observe)s" in sql        # filtre type = observe (lié)
    assert p == {"year": 2022, "code": "11", "tval": 6, "observe": "reg"}


def test_flux_carries_insee_car_workers_of_the_link():
    sql, _ = agg.build_flux("com", "com", "38185", 2022, month=6)
    assert "zone_exposed.observatory_mobpro_od" in sql
    assert "m.type = %(observe)s" in sql
    assert "m.territory_1 = od.territory_1 AND m.territory_2 = od.territory_2" in sql
    assert "AS car_workers" in sql


def test_flux_carries_driver_trips():
    sql, _ = agg.build_flux("com", "com", "38185", 2022, month=6)
    assert "passengers, trips, distance" in sql


def _assert_perimeter_any(sql):
    assert "WITH perim AS" in sql
    assert "ARRAY(SELECT DISTINCT" in sql
    assert "territory_1 = ANY((SELECT codes FROM perim)::varchar[])" in sql
    assert "territory_2 = ANY((SELECT codes FROM perim)::varchar[])" in sql
    assert "territory_1 IN" not in sql and "territory_2 IN" not in sql


def test_flux_perimeter_uses_any_cte():
    sql, _ = agg.build_flux("reg", "reg", "11", 2022, month=6)
    _assert_perimeter_any(sql)
    assert sql.count("t.reg = %(code)s") == 1


def test_best_flux_perimeter_uses_any_cte_and_com_type():
    sql, _ = agg.build_best_flux("reg", "11", 2022, 10, month=6)
    _assert_perimeter_any(sql)
    assert "type = 'com'" in sql


def test_flux_and_best_flux_custom_perimeter_with_any_cte():
    for sql in (agg.build_flux("custom", "custom", "12", 2022, month=6)[0],
                agg.build_best_flux("custom", "12", 2022, 10, month=6)[0]):
        _assert_perimeter_any(sql)
        assert "zone_exposed.observatory_custom_perimeters" in sql
        assert "t.custom" not in sql


def test_flux_quarter_grain_maps_od_quarter():
    sql, _ = agg.build_flux("reg", "reg", "11", 2022, trimester=2)
    assert "zone_exposed.od_quarter" in sql
    assert "quarter = %(tval)s" in sql


def test_incentive_emits_both_direction_constant():
    sql, _ = agg.build_incentive("reg", "11", 2022, month=6)
    assert "'both'::text AS direction" in sql
    assert "zone_exposed.incentive_month" in sql


def test_incentive_returns_disjoint_trip_counts():
    sql, _ = agg.build_incentive("reg", "11", 2022, month=6)
    for col in ("carpools", "carpools_collectivite_only", "carpools_collectivite_operator",
                "carpools_operator_only", "carpools_other", "no_incentive"):
        assert col in sql


def test_distances_requires_direction_filter():
    sql, p = agg.build_journeys_by_distances("reg", "11", 2022, "from", month=6)
    assert "direction = %(direction)s" in sql
    assert p["direction"] == "from"
    # hours ne filtre pas la direction
    sql_h, _ = agg.build_journeys_by_hours("reg", "11", 2022, month=6)
    assert "direction = %(direction)s" not in sql_h


def test_evol_indic_allowlist_fallback_journeys():
    # indic inconnu -> fallback journeys (garde anti-injection)
    sql, _ = agg.build_evol_flux("reg", "11", "DROP TABLE", 2, month=6)
    assert "sum(journeys::numeric) AS journeys" in sql
    assert "DROP TABLE" not in sql


def test_evol_flux_limit_is_past_times_12_plus_1():
    _, p = agg.build_evol_flux("reg", "11", "journeys", past=3, month=6)
    assert p["limit"] == 37


def test_keyfigures_composes_od_occupation_users():
    sql, _ = agg.build_keyfigures("reg", "11", 2022, month=6)
    assert "zone_exposed.od_month" in sql
    assert "zone_exposed.occupation_month" in sql
    assert "zone_exposed.users_month" in sql
    assert "intra_journeys" in sql


def test_keyfigures_carries_driver_trips_of_occupation():
    sql, _ = agg.build_keyfigures("reg", "11", 2022, month=6)
    assert "o.trips::int AS trips" in sql


def test_aires_optional_code_filter():
    sql_all, p_all = agg.build_aires_covoiturage("com", None)
    assert "insee IN" not in sql_all and p_all == {}
    sql_code, p_code = agg.build_aires_covoiturage("dep", "33")
    assert "insee IN" in sql_code and p_code == {"code": "33"}


# --- endpoints (fake DB) ---


class FakeCursor:
    def __init__(self, rows):
        self._rows = rows

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, sql, params):
        pass

    async def fetchall(self):
        return self._rows


class FakeConn:
    def __init__(self, rows):
        self._rows = rows

    def cursor(self):
        return FakeCursor(self._rows)


def client(rows):
    app = create_app()

    def override():
        @asynccontextmanager
        async def _acquire():
            yield FakeConn(rows)
        return _acquire

    app.dependency_overrides[get_conn] = override
    app.dependency_overrides[get_redis] = lambda: None
    return TestClient(app)


def test_flux_endpoint_gzipped_rows():
    rows = [{"ter_1": "Île-de-France", "passengers": 1198}]
    c = client(rows)
    r = c.get("/observatory/flux", params={"code": "11", "type": "reg", "observe": "reg", "year": 2022, "month": 6})
    assert r.status_code == 200
    assert r.headers["content-encoding"] == "gzip"
    assert r.json() == rows


def test_keyfigures_endpoint():
    rows = [{"code": "11", "journeys": 5, "intra_journeys": 2}]
    c = client(rows)
    r = c.get("/observatory/keyfigures", params={"code": "11", "type": "reg", "year": 2022, "month": 6})
    assert r.status_code == 200
    assert r.json() == rows


def test_aires_endpoint_without_code():
    rows = [{"id_lieu": "A1", "nom_lieu": "Aire test", "geom": {"type": "Point"}}]
    c = client(rows)
    r = c.get("/observatory/aires-covoiturage", params={"type": "com"})
    assert r.status_code == 200
    assert r.json() == rows


def test_journeys_by_distances_requires_direction():
    c = client([])
    r = c.get("/observatory/journeys-by-distances", params={"code": "11", "type": "reg", "year": 2022, "month": 6})
    assert r.status_code == 422  # direction manquante


def test_invalid_code_returns_422():
    c = client([])
    r = c.get("/observatory/flux", params={"code": "bad!code", "type": "reg", "observe": "reg", "year": 2022})
    assert r.status_code == 422


@pytest.mark.parametrize("builder", [agg.build_evol_flux, agg.build_evol_occupation])
def test_evol_series_stop_at_until_month(builder):
    sql, p = builder("reg", "11", "journeys", 2, 9, None, None, until_ym=2026 * 12 + 9)
    assert "year * 12 + month <= %(until_ym)s" in sql
    assert p["until_ym"] == 2026 * 12 + 9


@pytest.mark.parametrize("builder", [agg.build_evol_flux, agg.build_evol_occupation])
def test_evol_series_unbounded_without_until(builder):
    sql, p = builder("reg", "11", "journeys", 2, 9, None, None)
    assert "until_ym" not in sql and "until_ym" not in p


@pytest.mark.parametrize("builder", [agg.build_evol_flux, agg.build_evol_occupation])
def test_evol_series_until_ignored_outside_month_grain(builder):
    sql, p = builder("reg", "11", "journeys", 2, None, 2, None, until_ym=2026 * 12 + 9)
    assert "until_ym" not in sql and "until_ym" not in p


@pytest.mark.parametrize("route", ["evol-flux", "evol-occupation"])
def test_evol_series_endpoint_accepts_until(route):
    r = client([]).get(f"/observatory/{route}",
                       params={"code": "38", "type": "dep", "indic": "journeys", "month": 9,
                               "until": "2025-09"})
    assert r.status_code == 200


@pytest.mark.parametrize("until", ["2025-13", "2025-9", "25-09", "2025-09-01"])
def test_evol_series_endpoint_rejects_malformed_until(until):
    r = client([]).get("/observatory/evol-flux",
                       params={"code": "38", "type": "dep", "indic": "journeys", "until": until})
    assert r.status_code == 422


@pytest.mark.parametrize("builder,args", [
    (agg.build_occupation, ("dep", "com", "35", 2026, 10, None, None)),
    (agg.build_best_territories, ("dep", "com", "35", 2026, 10, 10, None, None)),
])
def test_occupation_returns_population(builder, args):
    sql, _ = builder(*args)
    assert "pop" in sql.split("FROM")[0]


def test_occupation_carries_driver_trips_and_insee_car_workers():
    sql, _ = agg.build_occupation("dep", "com", "35", 2026, 10)
    assert "journeys, trips," in sql
    assert "zone_exposed.observatory_mobpro_territory" in sql
    assert "m.type = o.type AND m.code = o.code" in sql
    assert "AS car_workers" in sql


def test_control_national_by_year_only():
    sql, p = agg.build_control(None)
    assert "zone_exposed.observatory_control_year" in sql
    assert "ORDER BY year" in sql
    assert "operator" not in sql and "code" not in sql
    assert p == {}


def test_control_serves_only_fully_published_years():
    sql, p = agg.build_control(2026 * 12 + 11)
    assert "year * 12 + 12 <= %(max_ym)s" in sql
    assert p == {"max_ym": 2026 * 12 + 11}


def test_control_endpoint_takes_no_territory():
    rows = [{"year": 2025, "months": 12, "carpools": 12_000_000, "invalid_share": 0.1}]
    c = client(rows)
    r = c.get("/observatory/control")
    assert r.status_code == 200
    assert r.json() == rows
