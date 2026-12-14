import { describe, expect, test } from "vitest";
import {
  codeLabel,
  comparisonLabel,
  monthEnd,
  lastConsolidatedMonth,
  meshLevelsFor,
  comparisonOptions,
  relativeTo,
  parsePeriod,
  apiPeriod,
  monthsInPeriod,
  periodLabel,
  periodOptions,
  referencePeriod,
  parseTerritoryUrl,
  territoryHref,
  resolveComparison,
  earliestMonth,
  defaultMesh,
} from "./territoryUrl";

// France par défaut : maille EPCI.
const defaultFilterValues = {
  maille: "epci",
  public: "any",
};

const parse = (qs: string) => parseTerritoryUrl(new URLSearchParams(qs));

describe("parseTerritoireUrl", () => {
  test("sans paramètre : France, Photo du mois, M-1, dernier mois", () => {
    expect(parse("")).toEqual({
      code: "XXXXX",
      type: "country",
      view: "mois",
      comparison: undefined,
      yearMonth: undefined,
      filters: defaultFilterValues,
    });
  });

  test("les anciens liens ?code=&type= restent valides", () => {
    expect(parse("code=35238&type=com")).toMatchObject({
      code: "35238",
      type: "com",
      view: "mois",
    });
  });

  test("lit vue, mois et comparaison", () => {
    expect(parse("code=35238&type=com&vue=flux&mois=2026-09&comparaison=1an"))
      .toEqual({
        code: "35238",
        type: "com",
        view: "flux",
        comparison: "1an",
        yearMonth: "2026-09",
        filters: { ...defaultFilterValues, maille: "com" },
      });
  });

  test("vue Comportements et son filtre de public", () => {
    const state = parse("vue=comportements&public=driver");
    expect(state.view).toBe("comportements");
    expect(state.filters.public).toBe("driver");
    expect(parse("vue=comportements&public=pietons").filters.public).toBe("any");
  });

  test("comparaison : période précédente ou n ans avant", () => {
    expect(parse("comparaison=3ans").comparison).toBe("3ans");
    expect(parse("comparaison=precedente").comparison).toBe("precedente");
    expect(parse("comparaison=annee").comparison).toBeUndefined();
    expect(parse("comparaison=0an").comparison).toBeUndefined();
  });

  test("valeurs inconnues ou mal formées : retombe sur les défauts", () => {
    expect(parse("type=planete&vue=admin&mois=2026-13&comparaison=m3"))
      .toEqual({
        code: "XXXXX",
        type: "country",
        view: "mois",
        comparison: undefined,
        yearMonth: undefined,
        filters: defaultFilterValues,
      });
  });

  test("lit les filtres propres aux vues, ignore les valeurs inconnues", () => {
    expect(parse("vue=flux&maille=epci&incitateur=tous").filters).toEqual({
      ...defaultFilterValues,
      maille: "epci",
    });
  });
});

describe("territoireHref", () => {
  const base = "/observatoire/territoire/";
  const state = parse("code=35238&type=com&vue=chiffres&mois=2026-09&comparaison=1an");

  test("sérialise l'état complet", () => {
    expect(territoryHref(base, state)).toBe(
      `${base}?code=35238&type=com&vue=chiffres&mois=2026-09&comparaison=1an`,
    );
  });

  test("omet les valeurs par défaut", () => {
    expect(territoryHref(base, parse("code=35238&type=com"))).toBe(
      `${base}?code=35238&type=com`,
    );
  });

  test("garde une comparaison choisie explicitement, même la période précédente", () => {
    expect(territoryHref(base, parse("code=35238&type=com&vue=comportements&comparaison=precedente"))).toBe(
      `${base}?code=35238&type=com&vue=comportements&comparaison=precedente`,
    );
  });

  test("applique un changement en gardant le reste", () => {
    expect(territoryHref(base, state, { view: "flux" })).toBe(
      `${base}?code=35238&type=com&vue=flux&mois=2026-09&comparaison=1an`,
    );
  });

  test("n'écrit que les filtres de la vue cible", () => {
    const flux = parse("code=35238&type=com&vue=flux&maille=epci&seuil=50");
    expect(territoryHref(base, flux)).toBe(
      `${base}?code=35238&type=com&vue=flux&maille=epci`,
    );
    expect(territoryHref(base, flux, { view: "chiffres" })).toBe(
      `${base}?code=35238&type=com&vue=chiffres`,
    );
  });

  test("la maille de la vue Où covoiture-t-on ? suit le territoire", () => {
    expect(parse("vue=flux&maille=h3").filters.maille).toBe("epci");
  });

  test("change un filtre", () => {
    const flux = parse("code=XXXXX&type=country&vue=flux");
    expect(territoryHref(base, flux, { filters: { ...flux.filters, maille: "dep" } }))
      .toBe(`${base}?code=XXXXX&type=country&vue=flux&maille=dep`);
  });

  test("aller-retour parse ∘ href", () => {
    const href = territoryHref(base, state);
    expect(parse(href.split("?")[1])).toEqual(state);
  });
});

describe("resolveComparison", () => {
  test("sans choix : défaut de la vue", () => {
    expect(resolveComparison(undefined, "1an", "2026-10")).toBe("1an");
    expect(resolveComparison(undefined, "precedente", "2026-10")).toBe("precedente");
  });

  test("le choix de l'URL l'emporte sur le défaut", () => {
    expect(resolveComparison("precedente", "1an", "2026-10")).toBe("precedente");
  });

  test("comparaison indisponible : première disponible", () => {
    expect(resolveComparison("1an", "1an", "2020-03")).toBe(comparisonOptions("2020-03")[0].value);
  });
});

describe("earliestMonth", () => {
  test("garde le plus ancien des deux mois", () => {
    expect(earliestMonth("2026-11", "2026-12")).toBe("2026-11");
    expect(earliestMonth("2026-11", "2026-09")).toBe("2026-09");
    expect(earliestMonth("2026-11", undefined)).toBe("2026-11");
  });
});

describe("lastConsolidatedMonth", () => {
  test("mois précédent publié 2 jours après sa fin, comme l'API", () => {
    expect(lastConsolidatedMonth(new Date(2026, 11, 3))).toBe("2026-11");
    expect(lastConsolidatedMonth(new Date(2026, 10, 24))).toBe("2026-10");
  });

  test("deux mois en arrière les 2 premiers jours", () => {
    expect(lastConsolidatedMonth(new Date(2026, 11, 2))).toBe("2026-10");
  });

  test("passage d'année", () => {
    expect(lastConsolidatedMonth(new Date(2027, 0, 2))).toBe("2026-11");
    expect(lastConsolidatedMonth(new Date(2027, 0, 3))).toBe("2026-12");
  });
});

describe("comparaisonLabel", () => {
  test("M-1 : mois précédent, y compris en janvier", () => {
    expect(comparisonLabel("2026-09", "precedente")).toBe("Septembre 2026 par rapport à août 2026");
    expect(comparisonLabel("2026-01", "precedente")).toBe("Janvier 2026 par rapport à décembre 2025");
  });

  test("M-12 : même mois l'année précédente", () => {
    expect(comparisonLabel("2026-09", "1an")).toBe("Septembre 2026 par rapport à septembre 2025");
  });

});

describe("finDeMois", () => {
  test("dernier jour du mois, années bissextiles comprises", () => {
    expect(monthEnd("2026-09")).toBe("30/09/2026");
    expect(monthEnd("2028-02")).toBe("29/02/2028");
    expect(monthEnd("2026-12")).toBe("31/12/2026");
  });
});

describe("codeLabel", () => {
  test("INSEE pour les mailles administratives, SIREN pour EPCI et AOM", () => {
    expect(codeLabel("com", "35238")).toBe("Code INSEE 35238");
    expect(codeLabel("dep", "35")).toBe("Code INSEE 35");
    expect(codeLabel("reg", "53")).toBe("Code INSEE 53");
    expect(codeLabel("epci", "243500139")).toBe("SIREN 243500139");
    expect(codeLabel("aom", "253514681")).toBe("SIREN 253514681");
    expect(codeLabel("custom", "42")).toBe("Identifiant 42");
  });

  test("pas de code pour la France", () => {
    expect(codeLabel("country", "XXXXX")).toBeUndefined();
  });
});

describe("parsePeriode", () => {
  test("reconnaît les quatre formats", () => {
    expect(parsePeriod("2026-09")).toEqual({ kind: "mois", year: 2026, n: 9 });
    expect(parsePeriod("2026-T3")).toEqual({ kind: "trimestre", year: 2026, n: 3 });
    expect(parsePeriod("2026-S2")).toEqual({ kind: "semestre", year: 2026, n: 2 });
    expect(parsePeriod("2026")).toEqual({ kind: "annee", year: 2026, n: 1 });
  });

  test("rejette les valeurs mal formées", () => {
    for (const v of ["2026-13", "2026-T5", "2026-S3", "26", "2026-T", "abc", ""]) {
      expect(parsePeriod(v)).toBeUndefined();
    }
  });
});

describe("periodeLabel", () => {
  test("libellés lisibles", () => {
    expect(periodLabel("2026-09")).toBe("Septembre 2026");
    expect(periodLabel("2026-T1")).toBe("1er trimestre 2026");
    expect(periodLabel("2026-T3")).toBe("3e trimestre 2026");
    expect(periodLabel("2026-S1")).toBe("1er semestre 2026");
    expect(periodLabel("2025")).toBe("Année 2025");
  });
});

describe("periodeReference", () => {
  test("mois : M-1 et M-12", () => {
    expect(referencePeriod("2026-09", "precedente")).toBe("2026-08");
    expect(referencePeriod("2026-01", "precedente")).toBe("2025-12");
    expect(referencePeriod("2026-09", "1an")).toBe("2025-09");
  });

  test("trimestre et semestre : période précédente ou N-1", () => {
    expect(referencePeriod("2026-T1", "precedente")).toBe("2025-T4");
    expect(referencePeriod("2026-T3", "1an")).toBe("2025-T3");
    expect(referencePeriod("2026-S1", "precedente")).toBe("2025-S2");
    expect(referencePeriod("2026-S2", "precedente")).toBe("2026-S1");
    expect(referencePeriod("2026-S2", "1an")).toBe("2025-S2");
  });

  test("année : N-1", () => {
    expect(referencePeriod("2025", "1an")).toBe("2024");
    expect(referencePeriod("2025", "precedente")).toBe("2024");
  });

  test("n ans avant", () => {
    expect(referencePeriod("2026-T3", "3ans")).toBe("2023-T3");
    expect(referencePeriod("2026-09", "2ans")).toBe("2024-09");
    expect(referencePeriod("2025", "4ans")).toBe("2021");
  });
});

describe("periodeOptions", () => {
  test("seules les périodes complètes au dernier mois consolidé", () => {
    expect(periodOptions("trimestre", "2026-10", 2026).map((o) => o.value)).toEqual([
      "2026-T3",
      "2026-T2",
      "2026-T1",
    ]);
    expect(periodOptions("trimestre", "2026-12", 2026)[0].value).toBe("2026-T4");
    expect(periodOptions("semestre", "2026-10", 2025).map((o) => o.value)).toEqual([
      "2026-S1",
      "2025-S2",
      "2025-S1",
    ]);
    expect(periodOptions("mois", "2026-02", 2026)).toEqual([
      { value: "2026-02", label: "Février 2026" },
      { value: "2026-01", label: "Janvier 2026" },
    ]);
  });

  test("par défaut, tout l'historique depuis janvier 2020", () => {
    const quarters = periodOptions("trimestre", "2026-10").map((o) => o.value);
    expect(quarters).toHaveLength(27);
    expect(quarters.at(-1)).toBe("2020-T1");
    expect(periodOptions("semestre", "2026-10").at(-1)?.value).toBe("2020-S1");
    expect(periodOptions("mois", "2026-10").at(-1)?.value).toBe("2020-01");
    expect(periodOptions("annee", "2026-10").map((o) => o.value)).toEqual([
      "2025",
      "2024",
      "2023",
      "2022",
      "2021",
      "2020",
    ]);
  });

  test("années : la liste dit déjà « Année », le choix n'affiche que le millésime", () => {
    expect(periodOptions("annee", "2026-10")[0]).toEqual({ value: "2025", label: "2025" });
    expect(periodOptions("trimestre", "2026-10")[0].label).toBe("3e trimestre 2026");
  });
});

describe("periodeApi", () => {
  test("paramètres de période de l'API observatoire", () => {
    expect(apiPeriod("2026-09")).toEqual({ year: 2026, month: 9 });
    expect(apiPeriod("2026-T3")).toEqual({ year: 2026, trimester: 3 });
    expect(apiPeriod("2026-S2")).toEqual({ year: 2026, semester: 2 });
    expect(apiPeriod("2025")).toEqual({ year: 2025 });
  });
});

describe("periode dans l'URL", () => {
  const base = "/observatoire/territoire/";

  test("lue seulement si valide et hors mois (le mois a son propre paramètre)", () => {
    expect(parse("vue=chiffres&periode=2026-T3").periodKey).toBe("2026-T3");
    expect(parse("vue=chiffres&periode=2026-T9").periodKey).toBeUndefined();
    expect(parse("vue=chiffres&periode=2026-09").periodKey).toBeUndefined();
  });

  test("vue Territoires : période choisie, sans filtre dans l'URL", () => {
    const state = parse("code=35238&type=com&vue=territoires&periode=2026-T3&maille=epci");
    expect(state.view).toBe("territoires");
    expect(state.periodKey).toBe("2026-T3");
    expect(territoryHref(base, state)).toBe(`${base}?code=35238&type=com&vue=territoires&periode=2026-T3`);
  });

  test("écrite pour les vues avec choix de période (Trajets, Flux, Incitations)", () => {
    const figures = parse("code=35238&type=com&vue=chiffres&periode=2026-S1&comparaison=1an");
    expect(territoryHref(base, figures)).toBe(
      `${base}?code=35238&type=com&vue=chiffres&comparaison=1an&periode=2026-S1`,
    );
    expect(territoryHref(base, figures, { view: "flux" })).toBe(
      `${base}?code=35238&type=com&vue=flux&comparaison=1an&periode=2026-S1`,
    );
    expect(territoryHref(base, figures, { view: "incitations" })).toBe(
      `${base}?code=35238&type=com&vue=incitations&comparaison=1an&periode=2026-S1`,
    );
    expect(territoryHref(base, figures, { view: "donnees" })).toBe(
      `${base}?code=35238&type=com&vue=donnees&comparaison=1an`,
    );
  });
});

describe("comparaisonLabel par période", () => {
  test("trimestre, semestre, année", () => {
    expect(comparisonLabel("2026-T3", "precedente")).toBe("3e trimestre 2026 par rapport au 2e trimestre 2026");
    expect(comparisonLabel("2026-S1", "1an")).toBe("1er semestre 2026 par rapport au 1er semestre 2025");
    expect(comparisonLabel("2025", "1an")).toBe("Année 2025 par rapport à l’année 2024");
    expect(comparisonLabel("2026-T3", "3ans")).toBe("3e trimestre 2026 par rapport au 3e trimestre 2023");
  });
});

describe("parRapportA", () => {
  test("accorde la préposition avec la période", () => {
    expect(relativeTo("2026-08")).toBe("par rapport à août 2026");
    expect(relativeTo("2026-T2")).toBe("par rapport au 2e trimestre 2026");
    expect(relativeTo("2025-S1")).toBe("par rapport au 1er semestre 2025");
    expect(relativeTo("2024")).toBe("par rapport à l’année 2024");
  });
});

describe("comparaisonOptions", () => {
  test("période précédente puis chaque année jusqu'en 2020", () => {
    expect(comparisonOptions("2022-T3")).toEqual([
      { value: "precedente", label: "Trimestre précédent" },
      { value: "1an", label: "Il y a 1 an" },
      { value: "2ans", label: "Il y a 2 ans" },
    ]);
    expect(comparisonOptions("2021-02").map((o) => o.label)).toEqual([
      "Mois précédent",
      "Il y a 1 an",
    ]);
    expect(comparisonOptions("2026-S1")[0].label).toBe("Semestre précédent");
  });

  test("année : pas de « précédente », qui se confond avec « il y a 1 an »", () => {
    expect(comparisonOptions("2022").map((o) => o.value)).toEqual(["1an", "2ans"]);
    expect(comparisonOptions("2022")[0].label).toBe("Il y a 1 an");
  });

  test("rien avant 2020", () => {
    expect(comparisonOptions("2020-T1")).toEqual([]);
    expect(comparisonOptions("2020")).toEqual([]);
    expect(comparisonOptions("2020-T2").map((o) => o.value)).toEqual(["precedente"]);
  });
});

describe("comparaisonLabel sans comparaison", () => {
  test("la période seule", () => {
    expect(comparisonLabel("2020", undefined)).toBe("Année 2020");
  });
});

describe("maillesPour", () => {
  test("seuls les échelons plus fins que le territoire", () => {
    expect(meshLevelsFor("country")).toEqual(["com", "epci", "aom", "dep", "reg"]);
    expect(meshLevelsFor("reg")).toEqual(["com", "epci", "aom", "dep"]);
    expect(meshLevelsFor("dep")).toEqual(["com", "epci", "aom"]);
    expect(meshLevelsFor("aom")).toEqual(["com", "epci"]);
    expect(meshLevelsFor("com")).toEqual(["com", "epci"]);
  });

  test("une maille de l'URL hors de la liste retombe sur la maille par défaut", () => {
    expect(parse("type=dep&vue=flux&maille=reg").filters.maille).toBe("com");
    expect(parse("type=country&vue=flux&maille=reg").filters.maille).toBe("reg");
  });
});

describe("maille par défaut", () => {
  test("EPCI pour la France et une région, commune en dessous", () => {
    expect(defaultMesh("country")).toBe("epci");
    expect(defaultMesh("reg")).toBe("epci");
    expect(defaultMesh("dep")).toBe("com");
    expect(defaultMesh("epci")).toBe("com");
    expect(defaultMesh("com")).toBe("com");
    expect(defaultMesh("custom")).toBe("com");
  });

  test("lue selon le territoire quand l'URL n'en donne pas", () => {
    expect(parse("type=reg&code=84&vue=flux").filters.maille).toBe("epci");
    expect(parse("type=dep&code=38&vue=flux").filters.maille).toBe("com");
  });

  test("omise de l'URL quand c'est celle du territoire", () => {
    const base = "/t/";
    expect(territoryHref(base, parse("type=reg&code=84&vue=flux"))).toBe(`${base}?code=84&type=reg&vue=flux`);
    expect(territoryHref(base, parse("type=reg&code=84&vue=flux&maille=com"))).toBe(
      `${base}?code=84&type=reg&vue=flux&maille=com`,
    );
  });

  test("changer de territoire repart de sa maille par défaut", () => {
    const base = "/t/";
    const dep = parse("type=dep&code=38&vue=flux");
    expect(territoryHref(base, dep, { code: "84", type: "reg" })).toBe(`${base}?code=84&type=reg&vue=flux`);
    const regCom = parse("type=reg&code=84&vue=flux&maille=com");
    expect(territoryHref(base, regCom, { code: "38", type: "dep" })).toBe(`${base}?code=38&type=dep&vue=flux`);
  });
});

describe("territoireHref : filtre de public", () => {
  const base = "/observatoire/territoire/";

  test("garde le public sur la vue Comportements, pas ailleurs", () => {
    const state = parse("code=200040715&type=epci&vue=comportements&public=passenger");
    expect(territoryHref(base, state)).toBe(`${base}?code=200040715&type=epci&vue=comportements&public=passenger`);
    expect(territoryHref(base, state, { view: "flux" })).toBe(`${base}?code=200040715&type=epci&vue=flux`);
  });
});

describe("monthsInPeriod", () => {
  test("mois d'une période", () => {
    expect(monthsInPeriod("2026-09")).toBe(1);
    expect(monthsInPeriod("2026-T3")).toBe(3);
    expect(monthsInPeriod("2026-S2")).toBe(6);
    expect(monthsInPeriod("2025")).toBe(12);
  });
});
