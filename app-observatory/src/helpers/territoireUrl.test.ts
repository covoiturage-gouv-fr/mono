import { describe, expect, test } from "vitest";
import {
  codeLabel,
  comparaisonLabel,
  finDeMois,
  lastConsolidatedMonth,
  maillesPour,
  comparaisonOptions,
  parRapportA,
  parsePeriode,
  periodeApi,
  periodeLabel,
  periodeOptions,
  periodeReference,
  parseTerritoireUrl,
  territoireHref,
} from "./territoireUrl";

const filtresDefaut = {
  maille: "com",
};

const parse = (qs: string) => parseTerritoireUrl(new URLSearchParams(qs));

describe("parseTerritoireUrl", () => {
  test("sans paramètre : France, Photo du mois, M-1, dernier mois", () => {
    expect(parse("")).toEqual({
      code: "XXXXX",
      type: "country",
      vue: "mois",
      comparaison: "precedente",
      mois: undefined,
      filtres: filtresDefaut,
    });
  });

  test("les anciens liens ?code=&type= restent valides", () => {
    expect(parse("code=35238&type=com")).toMatchObject({
      code: "35238",
      type: "com",
      vue: "mois",
    });
  });

  test("lit vue, mois et comparaison", () => {
    expect(parse("code=35238&type=com&vue=flux&mois=2026-09&comparaison=1an"))
      .toEqual({
        code: "35238",
        type: "com",
        vue: "flux",
        comparaison: "1an",
        mois: "2026-09",
        filtres: filtresDefaut,
      });
  });

  test("l'ancienne vue Comportements retombe sur la Photo du mois", () => {
    expect(parse("vue=comportements").vue).toBe("mois");
  });

  test("comparaison : période précédente ou n ans avant", () => {
    expect(parse("comparaison=3ans").comparaison).toBe("3ans");
    expect(parse("comparaison=annee").comparaison).toBe("precedente");
    expect(parse("comparaison=0an").comparaison).toBe("precedente");
  });

  test("valeurs inconnues ou mal formées : retombe sur les défauts", () => {
    expect(parse("type=planete&vue=admin&mois=2026-13&comparaison=m3"))
      .toEqual({
        code: "XXXXX",
        type: "country",
        vue: "mois",
        comparaison: "precedente",
        mois: undefined,
        filtres: filtresDefaut,
      });
  });

  test("lit les filtres propres aux vues, ignore les valeurs inconnues", () => {
    expect(parse("vue=flux&maille=epci&incitateur=tous").filtres).toEqual({
      ...filtresDefaut,
      maille: "epci",
    });
  });
});

describe("territoireHref", () => {
  const base = "/observatoire/territoire/";
  const state = parse("code=35238&type=com&vue=chiffres&mois=2026-09&comparaison=1an");

  test("sérialise l'état complet", () => {
    expect(territoireHref(base, state)).toBe(
      `${base}?code=35238&type=com&vue=chiffres&mois=2026-09&comparaison=1an`,
    );
  });

  test("omet les valeurs par défaut", () => {
    expect(territoireHref(base, parse("code=35238&type=com"))).toBe(
      `${base}?code=35238&type=com`,
    );
  });

  test("applique un changement en gardant le reste", () => {
    expect(territoireHref(base, state, { vue: "flux" })).toBe(
      `${base}?code=35238&type=com&vue=flux&mois=2026-09&comparaison=1an`,
    );
  });

  test("n'écrit que les filtres de la vue cible", () => {
    const flux = parse("code=35238&type=com&vue=flux&maille=epci&seuil=50");
    expect(territoireHref(base, flux)).toBe(
      `${base}?code=35238&type=com&vue=flux&maille=epci`,
    );
    expect(territoireHref(base, flux, { vue: "chiffres" })).toBe(
      `${base}?code=35238&type=com&vue=chiffres`,
    );
  });

  test("la maille de la vue Territoire & flux suit le territoire", () => {
    expect(parse("vue=flux&maille=h3").filtres.maille).toBe("com");
  });

  test("change un filtre", () => {
    const flux = parse("code=XXXXX&type=country&vue=flux");
    expect(territoireHref(base, flux, { filtres: { ...flux.filtres, maille: "dep" } }))
      .toBe(`${base}?code=XXXXX&type=country&vue=flux&maille=dep`);
  });

  test("aller-retour parse ∘ href", () => {
    const href = territoireHref(base, state);
    expect(parse(href.split("?")[1])).toEqual(state);
  });
});

describe("lastConsolidatedMonth", () => {
  test("mois précédent une fois la première semaine passée", () => {
    expect(lastConsolidatedMonth(new Date(2026, 10, 24))).toBe("2026-10");
  });

  test("deux mois en arrière pendant la première semaine", () => {
    expect(lastConsolidatedMonth(new Date(2026, 10, 5))).toBe("2026-09");
  });

  test("passage d'année", () => {
    expect(lastConsolidatedMonth(new Date(2027, 0, 3))).toBe("2026-11");
    expect(lastConsolidatedMonth(new Date(2027, 0, 20))).toBe("2026-12");
  });
});

describe("comparaisonLabel", () => {
  test("M-1 : mois précédent, y compris en janvier", () => {
    expect(comparaisonLabel("2026-09", "precedente")).toBe("Septembre 2026 par rapport à août 2026");
    expect(comparaisonLabel("2026-01", "precedente")).toBe("Janvier 2026 par rapport à décembre 2025");
  });

  test("M-12 : même mois l'année précédente", () => {
    expect(comparaisonLabel("2026-09", "1an")).toBe("Septembre 2026 par rapport à septembre 2025");
  });

});

describe("finDeMois", () => {
  test("dernier jour du mois, années bissextiles comprises", () => {
    expect(finDeMois("2026-09")).toBe("30/09/2026");
    expect(finDeMois("2028-02")).toBe("29/02/2028");
    expect(finDeMois("2026-12")).toBe("31/12/2026");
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
    expect(parsePeriode("2026-09")).toEqual({ kind: "mois", year: 2026, n: 9 });
    expect(parsePeriode("2026-T3")).toEqual({ kind: "trimestre", year: 2026, n: 3 });
    expect(parsePeriode("2026-S2")).toEqual({ kind: "semestre", year: 2026, n: 2 });
    expect(parsePeriode("2026")).toEqual({ kind: "annee", year: 2026, n: 1 });
  });

  test("rejette les valeurs mal formées", () => {
    for (const v of ["2026-13", "2026-T5", "2026-S3", "26", "2026-T", "abc", ""]) {
      expect(parsePeriode(v)).toBeUndefined();
    }
  });
});

describe("periodeLabel", () => {
  test("libellés lisibles", () => {
    expect(periodeLabel("2026-09")).toBe("Septembre 2026");
    expect(periodeLabel("2026-T1")).toBe("1er trimestre 2026");
    expect(periodeLabel("2026-T3")).toBe("3e trimestre 2026");
    expect(periodeLabel("2026-S1")).toBe("1er semestre 2026");
    expect(periodeLabel("2025")).toBe("Année 2025");
  });
});

describe("periodeReference", () => {
  test("mois : M-1 et M-12", () => {
    expect(periodeReference("2026-09", "precedente")).toBe("2026-08");
    expect(periodeReference("2026-01", "precedente")).toBe("2025-12");
    expect(periodeReference("2026-09", "1an")).toBe("2025-09");
  });

  test("trimestre et semestre : période précédente ou N-1", () => {
    expect(periodeReference("2026-T1", "precedente")).toBe("2025-T4");
    expect(periodeReference("2026-T3", "1an")).toBe("2025-T3");
    expect(periodeReference("2026-S1", "precedente")).toBe("2025-S2");
    expect(periodeReference("2026-S2", "precedente")).toBe("2026-S1");
    expect(periodeReference("2026-S2", "1an")).toBe("2025-S2");
  });

  test("année : N-1", () => {
    expect(periodeReference("2025", "1an")).toBe("2024");
    expect(periodeReference("2025", "precedente")).toBe("2024");
  });

  test("n ans avant", () => {
    expect(periodeReference("2026-T3", "3ans")).toBe("2023-T3");
    expect(periodeReference("2026-09", "2ans")).toBe("2024-09");
    expect(periodeReference("2025", "4ans")).toBe("2021");
  });
});

describe("periodeOptions", () => {
  test("seules les périodes complètes au dernier mois consolidé", () => {
    expect(periodeOptions("trimestre", "2026-10", 2026).map((o) => o.value)).toEqual([
      "2026-T3",
      "2026-T2",
      "2026-T1",
    ]);
    expect(periodeOptions("trimestre", "2026-12", 2026)[0].value).toBe("2026-T4");
    expect(periodeOptions("semestre", "2026-10", 2025).map((o) => o.value)).toEqual([
      "2026-S1",
      "2025-S2",
      "2025-S1",
    ]);
    expect(periodeOptions("mois", "2026-02", 2026)).toEqual([
      { value: "2026-02", label: "Février 2026" },
      { value: "2026-01", label: "Janvier 2026" },
    ]);
  });

  test("par défaut, tout l'historique depuis janvier 2020", () => {
    const trimestres = periodeOptions("trimestre", "2026-10").map((o) => o.value);
    expect(trimestres).toHaveLength(27);
    expect(trimestres.at(-1)).toBe("2020-T1");
    expect(periodeOptions("semestre", "2026-10").at(-1)?.value).toBe("2020-S1");
    expect(periodeOptions("mois", "2026-10").at(-1)?.value).toBe("2020-01");
    expect(periodeOptions("annee", "2026-10").map((o) => o.value)).toEqual([
      "2025",
      "2024",
      "2023",
      "2022",
      "2021",
      "2020",
    ]);
  });

  test("années : la liste dit déjà « Année », le choix n'affiche que le millésime", () => {
    expect(periodeOptions("annee", "2026-10")[0]).toEqual({ value: "2025", label: "2025" });
    expect(periodeOptions("trimestre", "2026-10")[0].label).toBe("3e trimestre 2026");
  });
});

describe("periodeApi", () => {
  test("paramètres de période de l'API observatoire", () => {
    expect(periodeApi("2026-09")).toEqual({ year: 2026, month: 9 });
    expect(periodeApi("2026-T3")).toEqual({ year: 2026, trimester: 3 });
    expect(periodeApi("2026-S2")).toEqual({ year: 2026, semester: 2 });
    expect(periodeApi("2025")).toEqual({ year: 2025 });
  });
});

describe("periode dans l'URL", () => {
  const base = "/observatoire/territoire/";

  test("lue seulement si valide et hors mois (le mois a son propre paramètre)", () => {
    expect(parse("vue=chiffres&periode=2026-T3").periode).toBe("2026-T3");
    expect(parse("vue=chiffres&periode=2026-T9").periode).toBeUndefined();
    expect(parse("vue=chiffres&periode=2026-09").periode).toBeUndefined();
  });

  test("écrite pour les vues avec choix de période (Chiffres par période, Territoire & flux, Incitations)", () => {
    const chiffres = parse("code=35238&type=com&vue=chiffres&periode=2026-S1&comparaison=1an");
    expect(territoireHref(base, chiffres)).toBe(
      `${base}?code=35238&type=com&vue=chiffres&comparaison=1an&periode=2026-S1`,
    );
    expect(territoireHref(base, chiffres, { vue: "flux" })).toBe(
      `${base}?code=35238&type=com&vue=flux&comparaison=1an&periode=2026-S1`,
    );
    expect(territoireHref(base, chiffres, { vue: "incitations" })).toBe(
      `${base}?code=35238&type=com&vue=incitations&comparaison=1an&periode=2026-S1`,
    );
    expect(territoireHref(base, chiffres, { vue: "donnees" })).toBe(
      `${base}?code=35238&type=com&vue=donnees&comparaison=1an`,
    );
  });
});

describe("comparaisonLabel par période", () => {
  test("trimestre, semestre, année", () => {
    expect(comparaisonLabel("2026-T3", "precedente")).toBe("3e trimestre 2026 par rapport au 2e trimestre 2026");
    expect(comparaisonLabel("2026-S1", "1an")).toBe("1er semestre 2026 par rapport au 1er semestre 2025");
    expect(comparaisonLabel("2025", "1an")).toBe("Année 2025 par rapport à l’année 2024");
    expect(comparaisonLabel("2026-T3", "3ans")).toBe("3e trimestre 2026 par rapport au 3e trimestre 2023");
  });
});

describe("parRapportA", () => {
  test("accorde la préposition avec la période", () => {
    expect(parRapportA("2026-08")).toBe("par rapport à août 2026");
    expect(parRapportA("2026-T2")).toBe("par rapport au 2e trimestre 2026");
    expect(parRapportA("2025-S1")).toBe("par rapport au 1er semestre 2025");
    expect(parRapportA("2024")).toBe("par rapport à l’année 2024");
  });
});

describe("comparaisonOptions", () => {
  test("période précédente puis chaque année jusqu'en 2020", () => {
    expect(comparaisonOptions("2022-T3")).toEqual([
      { value: "precedente", label: "Trimestre précédent" },
      { value: "1an", label: "Il y a 1 an" },
      { value: "2ans", label: "Il y a 2 ans" },
    ]);
    expect(comparaisonOptions("2021-02").map((o) => o.label)).toEqual([
      "Mois précédent",
      "Il y a 1 an",
    ]);
    expect(comparaisonOptions("2026-S1")[0].label).toBe("Semestre précédent");
  });

  test("année : pas de « précédente », qui se confond avec « il y a 1 an »", () => {
    expect(comparaisonOptions("2022").map((o) => o.value)).toEqual(["1an", "2ans"]);
    expect(comparaisonOptions("2022")[0].label).toBe("Il y a 1 an");
  });

  test("rien avant 2020", () => {
    expect(comparaisonOptions("2020-T1")).toEqual([]);
    expect(comparaisonOptions("2020")).toEqual([]);
    expect(comparaisonOptions("2020-T2").map((o) => o.value)).toEqual(["precedente"]);
  });
});

describe("comparaisonLabel sans comparaison", () => {
  test("la période seule", () => {
    expect(comparaisonLabel("2020", undefined)).toBe("Année 2020");
  });
});

describe("maillesPour", () => {
  test("seuls les échelons plus fins que le territoire", () => {
    expect(maillesPour("country")).toEqual(["com", "epci", "aom", "dep", "reg"]);
    expect(maillesPour("reg")).toEqual(["com", "epci", "aom", "dep"]);
    expect(maillesPour("dep")).toEqual(["com", "epci", "aom"]);
    expect(maillesPour("aom")).toEqual(["com", "epci"]);
    expect(maillesPour("com")).toEqual(["com", "epci"]);
  });

  test("une maille de l'URL hors de la liste retombe sur les communes", () => {
    expect(parse("type=dep&vue=flux&maille=reg").filtres.maille).toBe("com");
    expect(parse("type=country&vue=flux&maille=reg").filtres.maille).toBe("reg");
  });
});
