from api_datalake.repositories import observatory_aggregated as agg

from .test_aggregated import client
from .test_territory import COMMUNE, row

# Population totale de chaque référence (toutes ses communes, pas seulement celles du territoire).
POPS = {("epci", "200040715"): 450_000, ("aom", "253800825"): 650_000,
        ("dep", "38"): 1_270_000, ("reg", "84"): 8_100_000, ("country", "XXXXX"): 68_000_000}


def refs(type_, code, rows, pops=POPS):
    return [(r["type"], r["label"]) for r in agg.compare_references(type_, code, rows, pops)]


def test_commune_compares_to_epci_larger_aom_department_and_france():
    assert refs("com", "38185", COMMUNE) == [
        ("epci", "EPCI"), ("aom", "AOM"), ("dep", "Département"), ("country", "France")]


def test_aom_as_populated_as_epci_is_dropped():
    pops = {**POPS, ("aom", "253800825"): 450_000}
    assert ("aom", "AOM") not in refs("com", "38185", COMMUNE, pops)


def test_aom_slightly_larger_than_epci_is_kept():
    pops = {**POPS, ("aom", "253800825"): 450_001}
    assert ("aom", "AOM") in refs("com", "38185", COMMUNE, pops)


def test_regional_aom_is_labelled_region_aom():
    rows = [r for r in COMMUNE if r["level"] != "aom"] + [row("aom", "200053767", "Auvergne-Rhône-Alpes", 1000)]
    pops = {**POPS, ("aom", "200053767"): 1_800_000}
    assert ("aom", "Région (AOM)") in refs("com", "38185", rows, pops)


def test_epci_split_between_aoms_takes_the_main_one():
    rows = [
        row("epci", "E", "EPCI", 700),
        row("aom", "A1", "AOM 1", 500),
        row("aom", "A2", "AOM 2", 200),
        row("dep", "38", "Isère", 700),
        row("reg", "84", "ARA", 700),
        row("country", "XXXXX", "France", 700),
    ]
    pops = {("aom", "A1"): 900, ("aom", "A2"): 300, ("dep", "38"): 5000, ("country", "XXXXX"): 68_000}
    out = agg.compare_references("epci", "E", rows, pops)
    assert [(r["type"], r["code"], r["label"]) for r in out] == [
        ("aom", "A1", "AOM principale"), ("dep", "38", "Département"), ("country", "XXXXX", "France")]


def test_references_by_level():
    rows = [row("dep", "38", "Isère", 10), row("reg", "84", "ARA", 10), row("country", "XXXXX", "France", 10)]
    assert [t for t, _ in refs("aom", "253800825", rows)] == ["dep", "reg", "country"]
    assert [t for t, _ in refs("dep", "38", rows)] == ["reg", "country"]
    assert [t for t, _ in refs("reg", "84", rows)] == ["country"]
    assert [t for t, _ in refs("custom", "abc", rows)] == ["country"]
    assert refs("country", "XXXXX", [row("country", "XXXXX", "France", 10)]) == []


def test_reference_carries_its_total_population():
    out = agg.compare_references("com", "38185", COMMUNE, POPS)
    assert out[0] == {"type": "epci", "code": "200040715", "libelle": "Grenoble-Alpes-Métropole",
                      "label": "EPCI", "pop": 450_000}


def test_population_sql_reads_latest_vintage_per_level():
    sql, p = agg.build_population({"epci": "200040715", "aom": "253800825", "country": "XXXXX"})
    assert "zone_exposed.observatory_perimeters" in sql
    assert "max(year)" in sql
    assert "p.arr NOT IN (SELECT com FROM with_arr)" in sql
    assert p == {"epci": "200040715", "aom": "253800825", "country": "XXXXX"}
    assert "dep" not in sql


def test_compare_endpoint_returns_territory_then_references_with_figures():
    # Le faux client renvoie les mêmes lignes à chaque requête : seule la forme compte ici.
    rows = [dict(r, type=r["level"], total_pop=1000, journeys=10, role="any", active_users=5,
                 workers=600, car_workers=400, car_share=66.7) for r in COMMUNE]
    r = client(rows).get("/observatory/compare",
                         params={"code": "38185", "type": "com", "year": 2026, "month": 10})
    assert r.status_code == 200
    body = r.json()
    assert [e["type"] for e in body][:2] == ["com", "epci"]
    assert body[0]["label"] == "Territoire"
    assert "keyfigures" in body[0] and "behaviour" in body[0]
    assert body[0]["mobpro"] == {"workers": 600, "car_workers": 400, "car_share": 66.7}


def test_compare_unknown_territory_is_404():
    r = client([]).get("/observatory/compare", params={"code": "99999", "type": "com", "year": 2026, "month": 10})
    assert r.status_code == 404


def test_compare_unpublished_period_is_empty_without_query(monkeypatch):
    from api_datalake.routers import observatory as router
    monkeypatch.setattr(router, "published_until", lambda: "2026-11-01")
    r = client([]).get("/observatory/compare", params={"code": "38185", "type": "com", "year": 2026, "month": 11})
    assert r.status_code == 200
    assert r.json() == []


def test_mobpro_sql_reads_every_entry_in_one_query():
    sql, p = agg.build_mobpro([("com", "38185"), ("country", "XXXXX")])
    assert "zone_exposed.observatory_mobpro_territory" in sql
    assert "unnest(%(types)s::text[], %(codes)s::text[])" in sql
    assert p == {"types": ["com", "country"], "codes": ["38185", "XXXXX"]}


def test_mobpro_is_matched_by_type_and_code_and_null_when_missing():
    entries = [{"type": "com", "code": "38185"}, {"type": "epci", "code": "38185"},
               {"type": "custom", "code": "12"}]
    rows = [{"type": "com", "code": "38185", "workers": 9000, "car_workers": 5000, "car_share": 55.6}]
    agg.attach_mobpro(entries, rows)
    assert entries[0]["mobpro"] == {"workers": 9000, "car_workers": 5000, "car_share": 55.6}
    assert entries[1]["mobpro"] is None
    assert entries[2]["mobpro"] is None
