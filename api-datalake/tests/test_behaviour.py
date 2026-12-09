from api_datalake.repositories import observatory_aggregated as agg

from .test_aggregated import client


def test_behaviour_reads_exposed_month_for_all_roles():
    sql, p = agg.build_behaviour("epci", "200040715", 2026, 10)
    assert "zone_exposed.behaviour_month" in sql
    assert "role" not in p
    assert p == {"type": "epci", "code": "200040715", "year": 2026, "month": 10}


def test_behaviour_unknown_type_falls_back_to_com():
    _, p = agg.build_behaviour("evil; drop", "1", 2026, 10)
    assert p["type"] == "com"


def test_evol_behaviour_limits_past_and_cutoff():
    sql, p = agg.build_evol_behaviour("reg", "84", "driver", past=2, max_ym=2026 * 12 + 10)
    assert "zone_exposed.behaviour_month" in sql
    assert p["limit"] == 25
    assert p["role"] == "driver"
    assert p["max_ym"] == 2026 * 12 + 10
    assert "year * 12 + month <= %(max_ym)s" in sql


def test_evol_behaviour_without_cutoff_has_no_bound():
    sql, p = agg.build_evol_behaviour("reg", "84", "any", past=2, max_ym=None)
    assert "max_ym" not in sql and "max_ym" not in p


def test_evol_behaviour_ends_at_chosen_month():
    sql, p = agg.build_evol_behaviour("reg", "84", "any", past=2,
                                      max_ym=2026 * 12 + 10, until_ym=2025 * 12 + 6)
    assert "year * 12 + month <= %(max_ym)s" in sql
    assert p["max_ym"] == 2025 * 12 + 6
    assert p["limit"] == 25


def test_evol_behaviour_chosen_month_never_passes_publication():
    _, p = agg.build_evol_behaviour("reg", "84", "any", past=2,
                                    max_ym=2026 * 12 + 10, until_ym=2026 * 12 + 12)
    assert p["max_ym"] == 2026 * 12 + 10


def test_evol_behaviour_chosen_month_without_cutoff():
    sql, p = agg.build_evol_behaviour("reg", "84", "any", past=2,
                                      max_ym=None, until_ym=2025 * 12 + 6)
    assert "year * 12 + month <= %(max_ym)s" in sql
    assert p["max_ym"] == 2025 * 12 + 6


def test_evol_behaviour_endpoint_passes_chosen_month():
    r = client([]).get("/observatory/evol-behaviour",
                       params={"code": "38", "type": "dep", "year": 2025, "month": 6})
    assert r.status_code == 200


def test_evol_behaviour_month_needs_year():
    r = client([]).get("/observatory/evol-behaviour",
                       params={"code": "38", "type": "dep", "month": 6})
    assert r.status_code == 422


def test_evol_behaviour_year_needs_month():
    r = client([]).get("/observatory/evol-behaviour",
                       params={"code": "38", "type": "dep", "year": 2025})
    assert r.status_code == 422


def test_cohorts_window_is_twelve_months_before_chosen_month():
    sql, p = agg.build_cohorts("dep", "38", "passenger", 2026, 10)
    assert "zone_exposed.cohorts_month" in sql
    assert "cohort_year * 12 + cohort_month >= %(until_ym)s - 12" in sql
    assert "year * 12 + month <= %(until_ym)s" in sql
    assert p["until_ym"] == 2026 * 12 + 10


def test_cohorts_never_go_past_publication():
    _, p = agg.build_cohorts("dep", "38", "any", 2026, 12, max_ym=2026 * 12 + 10)
    assert p["until_ym"] == 2026 * 12 + 10


def test_behaviour_endpoint():
    rows = [{"role": "any", "active_users": 10, "retention_3m": 0.4}]
    r = client(rows).get("/observatory/behaviour",
                         params={"code": "38", "type": "dep", "year": 2026, "month": 10})
    assert r.status_code == 200
    assert r.json() == rows


def test_behaviour_requires_month():
    r = client([]).get("/observatory/behaviour", params={"code": "38", "type": "dep", "year": 2026})
    assert r.status_code == 422


def test_evol_behaviour_rejects_unknown_role():
    r = client([]).get("/observatory/evol-behaviour",
                       params={"code": "38", "type": "dep", "role": "admin"})
    assert r.status_code == 422


def test_cohorts_endpoint():
    rows = [{"cohort_year": 2026, "cohort_month": 6, "k": 3, "retention": 0.3}]
    r = client(rows).get("/observatory/cohorts",
                         params={"code": "38", "type": "dep", "role": "driver",
                                 "year": 2026, "month": 10})
    assert r.status_code == 200
    assert r.json() == rows


def test_keyfigures_sums_any_role_primo_over_period_months():
    sql, p = agg.build_keyfigures("dep", "38", 2026, trimester=2)
    assert "zone_exposed.behaviour_month" in sql
    assert "role = 'any'" in sql
    assert "(month - 1) / 3 + 1 = %(tval)s" in sql
    assert p["tval"] == 2


def test_keyfigures_year_takes_all_months():
    sql, _ = agg.build_keyfigures("dep", "38", 2026)
    behaviour = sql.split("behaviour AS (")[1].split(")")[0]
    assert "month" not in behaviour.replace("behaviour_month", "")
