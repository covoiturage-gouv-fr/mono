from api_datalake.repositories import observatory_aggregated as agg

from .test_aggregated import client


def row(level, code, libelle, pop, surface=10.0):
    return {"level": level, "code": code, "libelle": libelle, "pop": pop, "surface": surface}


# Commune de 1 000 habitants, une seule ligne par niveau.
COMMUNE = [
    row("arr", "38185", "Grenoble", 1000),
    row("com", "38185", "Grenoble", 1000),
    row("epci", "200040715", "Grenoble-Alpes-Métropole", 1000),
    row("aom", "253800825", "SMMAG", 1000),
    row("dep", "38", "Isère", 1000),
    row("reg", "84", "Auvergne-Rhône-Alpes", 1000),
    row("country", "XXXXX", "France", 1000),
]


def test_sql_reads_latest_vintage_and_skips_plm_communes():
    sql, p = agg.build_territory("epci", "200040715")
    assert "zone_exposed.observatory_perimeters" in sql
    assert "max(year)" in sql
    # Paris, Lyon et Marseille : ligne commune et lignes arrondissement, la population compterait deux fois.
    assert "p2.arr <> p2.com" in sql
    assert "p.arr NOT IN (SELECT com FROM with_arr)" in sql
    assert "p.epci = %(code)s" in sql
    assert p == {"code": "200040715"}


def test_sql_commune_matches_commune_or_arrondissement():
    sql, _ = agg.build_territory("com", "75056")
    assert "(p.arr = %(code)s OR p.com = %(code)s)" in sql


def test_sql_custom_reads_custom_perimeters():
    sql, _ = agg.build_territory("custom", "abc")
    assert "zone_exposed.observatory_custom_perimeters" in sql


def test_commune_has_all_parents():
    t = agg.summarize_territory("com", "38185", COMMUNE)
    assert t == {
        "type": "com",
        "code": "38185",
        "libelle": "Grenoble",
        "pop": 1000,
        "surface": 10.0,
        "parents": [
            {"type": "epci", "code": "200040715", "libelle": "Grenoble-Alpes-Métropole"},
            {"type": "aom", "code": "253800825", "libelle": "SMMAG"},
            {"type": "dep", "code": "38", "libelle": "Isère"},
            {"type": "reg", "code": "84", "libelle": "Auvergne-Rhône-Alpes"},
            {"type": "country", "code": "XXXXX", "libelle": "France"},
        ],
    }


def test_population_and_surface_sum_the_communes():
    rows = [
        row("epci", "E", "EPCI", 700, 4.0),
        row("dep", "38", "Isère", 500, 3.0),
        row("dep", "73", "Savoie", 200, 1.0),
        row("reg", "84", "ARA", 700, 4.0),
        row("country", "XXXXX", "France", 700, 4.0),
    ]
    t = agg.summarize_territory("epci", "E", rows)
    assert t["pop"] == 700
    assert t["surface"] == 4.0


def test_parent_spanning_two_departments_is_the_most_populated():
    rows = [
        row("epci", "E", "EPCI", 700),
        row("dep", "73", "Savoie", 200),
        row("dep", "38", "Isère", 500),
        row("reg", "84", "ARA", 700),
        row("country", "XXXXX", "France", 700),
    ]
    parents = agg.summarize_territory("epci", "E", rows)["parents"]
    assert [p["code"] for p in parents] == ["38", "84", "XXXXX"]


def test_commune_without_aom_skips_it():
    rows = [r for r in COMMUNE if r["level"] != "aom"] + [row("aom", None, None, 1000)]
    parents = agg.summarize_territory("com", "38185", rows)["parents"]
    assert "aom" not in [p["type"] for p in parents]


def test_arrondissement_takes_its_own_label():
    rows = [
        row("arr", "75101", "Paris 1er Arrondissement", 16000),
        row("com", "75056", "Paris", 16000),
        row("dep", "75", "Paris", 16000),
        row("reg", "11", "Île-de-France", 16000),
        row("country", "XXXXX", "France", 16000),
    ]
    t = agg.summarize_territory("com", "75101", rows)
    assert t["libelle"] == "Paris 1er Arrondissement"
    assert t["parents"][0] == {"type": "com", "code": "75056", "libelle": "Paris"}


def test_country_has_no_parent():
    rows = [row("country", "XXXXX", "France", 68_000_000)]
    t = agg.summarize_territory("country", "XXXXX", rows)
    assert t["libelle"] == "France"
    assert t["parents"] == []


def test_custom_has_population_but_no_parent_nor_label():
    rows = [row("country", "XXXXX", "France", 1200), row("dep", "38", "Isère", 1200)]
    t = agg.summarize_territory("custom", "abc", rows)
    assert t["pop"] == 1200
    assert t["libelle"] is None
    assert t["parents"] == []


def test_unknown_territory_is_none():
    assert agg.summarize_territory("epci", "nope", []) is None


def test_territory_endpoint():
    r = client(COMMUNE).get("/observatory/territory", params={"code": "38185", "type": "com"})
    assert r.status_code == 200
    assert r.json()["parents"][0]["type"] == "epci"


def test_territory_endpoint_unknown_is_404():
    r = client([]).get("/observatory/territory", params={"code": "99999", "type": "com"})
    assert r.status_code == 404
