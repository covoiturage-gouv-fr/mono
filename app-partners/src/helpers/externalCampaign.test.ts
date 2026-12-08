import {
  normalizeMultiline,
  campaignListScope,
  crossRuleIssues,
  canCreateCampaign,
  canEditCampaign,
  emptyExternalCampaign,
  normalizeLine,
  rejectionReasonSchema,
  type ExternalCampaignForm,
  externalCampaignSchema,
  fromApiRow,
  toApiPayload,
  visibleErrors,
  withoutStale,
} from "@/helpers/externalCampaign";
import { describe, expect, it } from "vitest";

const valid = {
  ...emptyExternalCampaign(),
  territory: { type: "custom", code: "36709", label: "PETR Alsace du Nord" },
  operator_ids: [3],
  // Au moins une incitation : montant conducteur, gratuité ou réduction.
  conducteur_montant_min_par_passager: 1,
  date_debut: "2026-01-01",
  date_fin: "2026-12-31",
  trajet_classe_preuve: ["C"],
};

const fieldErrors = (row: Record<string, unknown>) => {
  const r = externalCampaignSchema.safeParse(row);
  return r.success ? {} : r.error.flatten().fieldErrors;
};

describe("externalCampaignSchema", () => {
  it("accepte une campagne complète", () => {
    expect(externalCampaignSchema.safeParse(valid).success).toBe(true);
  });

  it("accepte une campagne sans date de fin", () => {
    expect(externalCampaignSchema.safeParse({ ...valid, date_fin: null }).success).toBe(true);
  });

  it("exige un territoire", () => {
    expect(fieldErrors({ ...valid, territory: null })).toHaveProperty("territory");
  });

  it("exige au moins un opérateur", () => {
    expect(fieldErrors({ ...valid, operator_ids: [] })).toHaveProperty("operator_ids");
  });

  it("refuse une fin avant le début", () => {
    expect(fieldErrors({ ...valid, date_fin: "2025-12-31" })).toHaveProperty("date_fin");
  });

  it("accepte une campagne d'une seule journée", () => {
    expect(externalCampaignSchema.safeParse({ ...valid, date_fin: valid.date_debut }).success).toBe(true);
  });

  it("refuse un montant min conducteur supérieur au max", () => {
    const row = { ...valid, conducteur_montant_min_par_passager: 3, conducteur_montant_max_par_passager: 2 };
    expect(fieldErrors(row)).toHaveProperty("conducteur_montant_min_par_passager");
  });

  it("refuse une distance min supérieure à la max", () => {
    expect(fieldErrors({ ...valid, trajet_distance_min: 80, trajet_distance_max: 5 })).toHaveProperty(
      "trajet_distance_min",
    );
  });

  it("refuse un montant négatif", () => {
    expect(fieldErrors({ ...valid, budget_incitations: -1 })).toHaveProperty("budget_incitations");
  });

  it("exige l'éligibilité quand la gratuité passager est cochée", () => {
    expect(fieldErrors({ ...valid, passager_gratuite: true })).toHaveProperty("passager_eligible_gratuite");
    expect(
      externalCampaignSchema.safeParse({ ...valid, passager_gratuite: true, passager_eligible_gratuite: "tous" })
        .success,
    ).toBe(true);
  });

  it("exige l'éligibilité quand la réduction de ticket est cochée", () => {
    expect(fieldErrors({ ...valid, passager_reduction_ticket: true })).toHaveProperty("passager_eligibilite_reduction");
  });

  it("exige la liste des zones quand une exclusion est cochée", () => {
    expect(fieldErrors({ ...valid, zone_exclusion: true })).toHaveProperty("zone_exclusion_liste");
    expect(fieldErrors({ ...valid, zone_exclusion: true, zone_exclusion_liste: "   " })).toHaveProperty(
      "zone_exclusion_liste",
    );
  });

  it("exige au moins une classe de preuve", () => {
    expect(fieldErrors({ ...valid, trajet_classe_preuve: [] })).toHaveProperty("trajet_classe_preuve");
  });

  it("refuse un lien qui n'est pas une URL http(s)", () => {
    expect(fieldErrors({ ...valid, lien_page_collectivite: "javascript:alert(1)" })).toHaveProperty(
      "lien_page_collectivite",
    );
    expect(
      externalCampaignSchema.safeParse({ ...valid, lien_page_collectivite: "https://example.org/covoit" }).success,
    ).toBe(true);
  });
});

describe("canEditCampaign", () => {
  const draft = "draft" as const;
  const mono = { operator_ids: [3], created_by_operator_id: 3, created_by_territory_id: null, status: draft };
  const multi = { operator_ids: [3, 5], created_by_operator_id: null, created_by_territory_id: null, status: draft };
  const byTerritory = { operator_ids: [3, 5], created_by_operator_id: null, created_by_territory_id: 7, status: draft };
  const territory = (role: string, territory_id: number) => ({ role, operator_id: null, territory_id });

  it("laisse les admins RPC tout modifier, pas les registry.user", () => {
    expect(canEditCampaign(multi, { role: "registry.user", operator_id: null })).toBe(false);
  });

  it("laisse l'équipe RPC tout modifier", () => {
    expect(canEditCampaign(multi, { role: "registry.admin", operator_id: null })).toBe(true);
  });

  it("laisse un opérateur modifier sa campagne mono-opérateur", () => {
    expect(canEditCampaign(mono, { role: "operator.admin", operator_id: 3 })).toBe(true);
  });

  it("refuse à un opérateur une campagne multi-opérateurs où il est listé", () => {
    expect(canEditCampaign(multi, { role: "operator.admin", operator_id: 3 })).toBe(false);
  });

  it("refuse à un opérateur la campagne d'un autre", () => {
    expect(canEditCampaign(mono, { role: "operator.admin", operator_id: 5 })).toBe(false);
  });

  it("laisse un admin territoire modifier les campagnes que l'API lui liste, quel qu'en soit l'auteur", () => {
    expect(canEditCampaign(byTerritory, territory("territory.admin", 7))).toBe(true);
    expect(canEditCampaign(mono, territory("territory.admin", 7))).toBe(true);
    expect(canEditCampaign(byTerritory, territory("territory.user", 7))).toBe(false);
  });

  it("réserve une campagne publiée à l'équipe RPC", () => {
    const published = { ...mono, status: "published" as const };
    expect(canEditCampaign(published, { role: "registry.admin", operator_id: null })).toBe(true);
    expect(canEditCampaign(published, { role: "operator.admin", operator_id: 3 })).toBe(false);
    expect(canEditCampaign({ ...byTerritory, status: "published" }, territory("territory.admin", 7))).toBe(false);
    expect(canEditCampaign({ ...mono, status: "rejected" }, { role: "operator.admin", operator_id: 3 })).toBe(true);
  });

  it("met les comptes operator.user en lecture seule", () => {
    expect(canEditCampaign(mono, { role: "operator.user", operator_id: 3 })).toBe(false);
  });
});

describe("canCreateCampaign", () => {
  it("réserve la saisie aux admins RPC et opérateur", () => {
    expect(canCreateCampaign("registry.admin")).toBe(true);
    expect(canCreateCampaign("operator.admin")).toBe(true);
    expect(canCreateCampaign("territory.admin")).toBe(true);
    expect(canCreateCampaign("territory.user")).toBe(false);
    expect(canCreateCampaign("operator.user")).toBe(false);
    expect(canCreateCampaign("registry.user")).toBe(false);
  });
});

describe("conversion API", () => {
  const form = {
    ...valid,
    budget_incitations: 50000,
    conducteur_montant_min_par_passager: 1.15,
  } as ExternalCampaignForm;

  it("aplatit le territoire et convertit les euros en centimes entiers", () => {
    const payload = toApiPayload(form);
    expect(payload).toMatchObject({
      territory_type: "custom",
      territory_code: "36709",
      budget_incitations: 5000000,
      conducteur_montant_min_par_passager: 115,
      passager_montant_ticket: null,
      trajet_distance_max: null,
    });
    expect(payload).not.toHaveProperty("territory");
    // Le serveur déduit le libellé du référentiel : il n'est jamais envoyé.
    expect(payload).not.toHaveProperty("territory_label");
  });

  it("ne renvoie pas les champs posés par le serveur", () => {
    const row = {
      ...form,
      status: "rejected",
      rejection_reason: "Doublon",
      created_by_operator_id: 3,
      created_by_user_id: 9,
      updated_by_user_id: 9,
      published_by: 1,
      created_at: "2026-01-01",
      validated_at: null,
    };
    const payload = toApiPayload(row);
    for (
      const k of [
        "status",
        "rejection_reason",
        "created_by_operator_id",
        "created_by_user_id",
        "updated_by_user_id",
        "published_by",
        "created_at",
        "validated_at",
      ]
    ) {
      expect(payload).not.toHaveProperty(k);
    }
  });

  it("relit une ligne de l'API dans le format du formulaire", () => {
    const meta = {
      uuid: "8a9d2da9-39e3-4db7-be8e-12b4d2179fda",
      status: "rejected" as const,
      rejection_reason: "Doublon de la campagne 12",
      updated_at: "2026-12-07T10:00:00.123Z",
      created_by_operator_id: 3,
      created_by_territory_id: null,
    };
    expect(fromApiRow({ ...toApiPayload(form), territory_label: "PETR Alsace du Nord", ...meta })).toEqual({
      ...form,
      ...meta,
    });
  });
});

describe("campaignListScope", () => {
  const admin = { operator_id: null, territory_id: null };

  it("hors simulation, la liste suit la session sans filtre", () => {
    expect(campaignListScope(admin, undefined)).toEqual({ params: {}, pending: false });
    expect(campaignListScope({ operator_id: 3, territory_id: null }, undefined)).toEqual({
      params: {},
      pending: false,
    });
  });

  it("en simulation, filtre sur l'opérateur ou le territoire choisi", () => {
    expect(campaignListScope({ ...admin, operator_id: 3 }, "operator")).toEqual({
      params: { operator_id: 3 },
      pending: false,
    });
    expect(campaignListScope({ ...admin, territory_id: 7 }, "territory")).toEqual({
      params: { territory_id: 7 },
      pending: false,
    });
  });

  it("en simulation sans choix, n'affiche rien plutôt que toutes les campagnes", () => {
    expect(campaignListScope(admin, "operator").pending).toBe(true);
    expect(campaignListScope({ ...admin, operator_id: 3 }, "territory").pending).toBe(true);
  });
});

describe("visibleErrors", () => {
  const errors = {
    date_debut: ["Date de début requise"],
    date_fin: ["La date de fin doit suivre la date de début"],
    budget_incitations: ["Le montant doit être positif"],
  };

  it("n'affiche rien tant que rien n'est touché", () => {
    expect(visibleErrors(errors, new Set(), false)).toEqual({});
  });

  it("affiche l'erreur d'un champ touché seulement", () => {
    expect(visibleErrors(errors, new Set(["budget_incitations"]), false)).toEqual({
      budget_incitations: "Le montant doit être positif",
    });
  });

  it("révèle une règle croisée quand le champ lié est touché", () => {
    expect(visibleErrors({ date_fin: errors.date_fin }, new Set(["date_debut"]), false)).toEqual({
      date_fin: "La date de fin doit suivre la date de début",
    });
  });

  it("n'affiche pas l'erreur d'un champ lié dans l'autre sens", () => {
    expect(visibleErrors({ date_debut: errors.date_debut }, new Set(["date_fin"]), false)).toEqual({});
  });

  it("affiche tout au submit", () => {
    expect(Object.keys(visibleErrors(errors, new Set(), true))).toEqual([
      "date_debut",
      "date_fin",
      "budget_incitations",
    ]);
  });

  it("couvre chaque règle croisée du schéma", () => {
    const touched = new Set(["passager_gratuite", "zone_exclusion", "conducteur_montant_max_par_passager"]);
    const row = {
      ...valid,
      passager_gratuite: true,
      zone_exclusion: true,
      conducteur_montant_min_par_passager: 5,
      conducteur_montant_max_par_passager: 1,
    };
    expect(Object.keys(visibleErrors(fieldErrors(row), touched, false)).sort()).toEqual([
      "conducteur_montant_min_par_passager",
      "passager_eligible_gratuite",
      "zone_exclusion_liste",
    ]);
  });

  it("révèle date_fin avec un territoire vide quand date_debut est touché", () => {
    const draft = { ...emptyExternalCampaign(), date_debut: "2026-05-01", date_fin: "2026-04-01" };
    const errors: Record<string, string[]> = {};
    for (const { path, message } of crossRuleIssues(draft)) errors[path] = [message];
    expect(visibleErrors(errors, new Set(["date_debut"]), false)).toEqual({
      date_fin: "La date de fin doit suivre la date de début",
    });
  });
});

describe("crossRuleIssues", () => {
  it("tolère null, NaN et chaînes vides", () => {
    expect(
      crossRuleIssues({
        date_debut: "",
        date_fin: "",
        conducteur_montant_min_par_passager: NaN,
        conducteur_montant_max_par_passager: 1,
        trajet_distance_min: null,
        trajet_distance_max: 2,
        zone_exclusion: false,
      }),
    ).toEqual([]);
  });
});

describe("durcissement des saisies (mêmes règles que l'API)", () => {
  const errs = (patch: Record<string, unknown>) => fieldErrors({ ...valid, ...patch });
  const year = new Date().getUTCFullYear();

  it("borne les années de 2010 à l'année courante + 2", () => {
    expect(errs({ date_debut: `${year + 2}-01-01`, date_fin: `${year + 2}-12-31` })).toEqual({});
    expect(errs({ date_debut: "2010-01-01", date_fin: "2012-12-31" })).toEqual({});
    for (const date_debut of ["0000-01-01", "1900-01-01", "2009-12-31", `${year + 3}-01-01`]) {
      expect(errs({ date_debut, date_fin: null }).date_debut).toBeDefined();
    }
  });

  it("borne date_fin à l'année courante + 2 + 5, la durée fait le reste", () => {
    expect(errs({ date_debut: `${year}-09-01`, date_fin: `${year + 3}-08-31` })).toEqual({});
    expect(errs({ date_debut: `${year + 2}-01-01`, date_fin: `${year + 7}-01-01` })).toEqual({});
    expect(errs({ date_debut: `${year + 2}-01-01`, date_fin: `${year + 7}-01-02` }).date_fin).toBeDefined();
    expect(errs({ date_debut: `${year}-01-01`, date_fin: `${year + 8}-01-01` }).date_fin).toBeDefined();
  });

  it("traite en temps linéaire un texte pathologique de 2 Mo", () => {
    const hostile = ["x" + " ".repeat(2_000_000) + "x", "\n".repeat(2_000_000), "- ".repeat(1_000_000)];
    for (const v of hostile) {
      const start = performance.now();
      expect(rejectionReasonSchema.safeParse(v).success).toBe(false);
      for (const k of ["zone_exclusion_liste", "autre_exclusion", "autres_informations"]) {
        expect((errs({ [k]: v }) as Record<string, unknown>)[k]).toBeDefined();
      }
      expect(performance.now() - start).toBeLessThan(1000);
    }
  });

  it("réécrit « + de » en début de ligne, les autres puces en « * »", () => {
    expect(normalizeMultiline("+ de 18 ans")).toBe("plus de 18 ans");
    expect(normalizeMultiline("+ d'infos")).toBe("plus d'infos");
    expect(normalizeMultiline("+ d’infos")).toBe("plus d'infos");
    expect(normalizeMultiline("pour les + de 18 ans")).toBe("pour les + de 18 ans");
    expect(normalizeMultiline("+ item")).toBe("* item");
    expect(normalizeMultiline("- item")).toBe("* item");
  });

  it("réécrit « + de » sans tenir compte de la casse ni du nombre d'espaces", () => {
    expect(normalizeMultiline("+ DE 18 ans")).toBe("plus DE 18 ans");
    expect(normalizeMultiline("+  de 18 ans")).toBe("plus de 18 ans");
    expect(normalizeMultiline("+   D'infos")).toBe("plus D'infos");
  });

  it("refuse les liens Markdown à schéma dangereux dans les textes libres", () => {
    for (const k of ["zone_exclusion_liste", "autre_exclusion", "autres_informations"]) {
      for (const link of ["[a](javascript:alert(1))", "[a]( JavaScript:x)", "[a](data:text/html,x)", "[a](VBScript:x)", "[a]: javascript:x"]) {
        const patch = { [k]: `voir ${link}`, ...(k === "zone_exclusion_liste" ? { zone_exclusion: true } : {}) };
        expect((errs(patch) as Record<string, string[]>)[k], `${k} ${link}`).toEqual([
          "Les liens javascript:, data: et vbscript: sont interdits",
        ]);
      }
    }
    expect(errs({ autres_informations: "[a](https://example.org) et data: brut" })).toEqual({});
  });

  it("ignore les règles de date quand une date est impossible", () => {
    expect(crossRuleIssues({ date_debut: "2026-01-01", date_fin: "2026-02-30" })).toEqual([]);
    expect(crossRuleIssues({ date_debut: "2026-02-30", date_fin: "2020-01-01" })).toEqual([]);
    expect(Object.keys(errs({ date_fin: "2026-02-30" }))).toEqual(["date_fin"]);
    expect(errs({ date_fin: "2026-02-30" }).date_fin).toEqual(["Date invalide"]);
  });

  it("refuse les caractères hors liste blanche sans les effacer", () => {
    for (const v of ["a\u200bb", "a\u202eb", "a\u{1F600}", "<b>", "a\tb", "a|b", "@a", "=1+1", "a\nb"]) {
      expect(rejectionReasonSchema.safeParse(v).success, JSON.stringify(v)).toBe(false);
    }
    for (const v of ["a\u200bb", "a\u202eb", "a\u{1F600}", "<b>", "a\tb", "a|b", "a{b}"]) {
      expect(errs({ autres_informations: v }).autres_informations).toBeDefined();
    }
    expect(errs({ autres_informations: "- Jeunes (18-25 ans)\n+ **Étudiants** : 50 % > 3 € ?" })).toEqual({});
    for (const v of ["=1+1", "-1+2", "+33", "  -2"]) {
      expect(errs({ autres_informations: v }).autres_informations).toBeDefined();
    }
  });

  it("réécrit les puces « - » / « + » en « * » (open data)", () => {
    expect(normalizeMultiline("- a\n+ b\nc - d")).toBe("* a\n* b\nc - d");
  });

  it("normalise avant envoi : code en majuscules, guillemets, ellipse, sauts de ligne", () => {
    const payload = toApiPayload({
      ...valid,
      territory: { type: "com", code: "2a004", label: "Côte d'Or" },
      autres_informations: " « a »\r\n\r\n\r\n\r\n“b”… ",
    } as ExternalCampaignForm);
    expect(payload.territory_code).toBe("2A004");
    expect(payload.autres_informations).toBe('« a »\n\n"b"...');
  });

  it("normalise les libellés comme l'API : apostrophe, guillemets, tirets, ellipse, espaces", () => {
    expect(normalizeLine("  Côte  d’Or  ")).toBe("Côte d'Or");
    expect(normalizeLine("“Bonjour” „monde″ …")).toBe('"Bonjour" "monde" ...');
    expect(normalizeLine("CC Terre\u00a0\u2013 Sud")).toBe("CC Terre - Sud");
  });

  it("autorise : ; ° % et \" dans un libellé d'une ligne, ° dans une description", () => {
    expect(rejectionReasonSchema.safeParse('Doublon : 50 % ; 12° "x"').success).toBe(true);
    expect(errs({ autres_informations: "Pente de 12°" })).toEqual({});
    for (const v of ["=1+1", "-1", "+33", "@a"]) expect(rejectionReasonSchema.safeParse(v).success).toBe(false);
  });

  it("borne le motif de refus à 500 caractères, une ligne", () => {
    expect(rejectionReasonSchema.safeParse("x".repeat(500)).success).toBe(true);
    expect(rejectionReasonSchema.safeParse("x".repeat(501)).success).toBe(false);
    expect(rejectionReasonSchema.safeParse("   ").success).toBe(false);
    expect(rejectionReasonSchema.safeParse("a\nb").success).toBe(false);
  });

  it("n'exige plus le libellé du territoire, que le serveur déduit", () => {
    expect(errs({ territory: { ...valid.territory, label: "" } }).territory).toBeUndefined();
  });

  it("exige au moins une incitation", () => {
    const none = { conducteur_montant_min_par_passager: null, conducteur_montant_max_par_passager: null };
    expect(crossRuleIssues({ ...none, passager_gratuite: false, passager_reduction_ticket: false })).toEqual([
      {
        path: "conducteur_montant_max_par_passager",
        message: "Renseignez au moins une incitation : montant conducteur, gratuité ou réduction du ticket",
      },
    ]);
    expect(errs(none).conducteur_montant_max_par_passager).toBeDefined();
    expect(crossRuleIssues({ ...none, passager_gratuite: true, passager_eligible_gratuite: "tous", passager_reduction_ticket: false })).toEqual([]);
    expect(crossRuleIssues({ ...none, passager_gratuite: false, passager_reduction_ticket: true, passager_eligibilite_reduction: "tous" })).toEqual([]);
    const noIncentive = [{
      path: "conducteur_montant_max_par_passager",
      message: "Renseignez au moins une incitation : montant conducteur, gratuité ou réduction du ticket",
    }];
    for (const amounts of [
      { conducteur_montant_min_par_passager: 0, conducteur_montant_max_par_passager: 0 },
      { conducteur_montant_min_par_passager: 0, conducteur_montant_max_par_passager: null },
      { conducteur_montant_min_par_passager: null, conducteur_montant_max_par_passager: 0 },
    ]) {
      expect(crossRuleIssues({ ...amounts, passager_gratuite: false, passager_reduction_ticket: false })).toEqual(noIncentive);
    }
    expect(crossRuleIssues({ conducteur_montant_min_par_passager: 0, conducteur_montant_max_par_passager: 1, passager_gratuite: false, passager_reduction_ticket: false })).toEqual([]);
  });

  it("exige un maximum d'au moins 1 quand il est renseigné", () => {
    const at = (field: string, v: unknown) => (errs({ [field]: v }) as Record<string, unknown>)[field];
    for (const field of ["budget_incitations", "conducteur_montant_max_par_mois"]) {
      expect(at(field, 0.01), field).toBeUndefined();
      expect(at(field, 0), field).toBeDefined();
    }
    for (const field of ["conducteur_trajets_max_par_mois", "passager_trajets_max_par_mois", "trajet_distance_max"]) {
      expect(at(field, 1), field).toBeUndefined();
      expect(at(field, 0), field).toBeDefined();
      expect(at(field, null), field).toBeUndefined();
    }
  });

  it("refuse un lien non ASCII, avec identifiants, sans domaine, ou une IP", () => {
    for (const v of ["https://user:pass@example.org", "https://example.org/é", "https://localhost/", "https://127.0.0.1/", "https://a"]) {
      expect(errs({ lien_page_collectivite: v }).lien_page_collectivite).toBeDefined();
    }
    expect(errs({ lien_page_collectivite: "https://www.exemple.fr/covoiturage?a=1" })).toEqual({});
  });

  it("refuse un lien en http", () => {
    expect(errs({ lien_page_collectivite: "http://www.exemple.fr/" }).lien_page_collectivite).toBeDefined();
  });

  it("borne les montants (€), distances et nombres de trajets", () => {
    const bounds: [keyof ReturnType<typeof errs>, number][] = [
      ["budget_incitations", 50_000_000],
      ["conducteur_montant_min_par_passager", 20],
      ["conducteur_montant_max_par_passager", 20],
      ["conducteur_montant_max_par_mois", 1000],
      ["conducteur_trajets_max_par_mois", 200],
      ["passager_trajets_max_par_mois", 200],
      ["trajet_distance_min", 300],
      ["trajet_distance_max", 300],
    ];
    for (const [field, max] of bounds) {
      expect(errs({ [field]: max })[field], field).toBeUndefined();
      expect(errs({ [field]: max + 1 })[field], field).toBeDefined();
    }
  });

  it("limite la durée à 5 ans", () => {
    expect(crossRuleIssues({ date_debut: "2020-01-01", date_fin: "2025-01-01" })).toEqual([]);
    expect(crossRuleIssues({ date_debut: "2020-01-01", date_fin: "2025-01-02" }).map((i) => i.path)).toEqual(["date_fin"]);
  });

  it("n'accepte un prix payé par le passager que si la réduction est cochée", () => {
    expect(crossRuleIssues({ passager_montant_ticket: 3 }).map((i) => i.path)).toEqual(["passager_montant_ticket"]);
    const reduction = { passager_reduction_ticket: true, passager_eligibilite_reduction: "tous" };
    expect(crossRuleIssues({ passager_montant_ticket: 3, ...reduction })).toEqual([]);
    expect(withoutStale({ passager_reduction_ticket: false, passager_montant_ticket: 3 }).passager_montant_ticket).toBeNull();
  });

  it("refuse les opérateurs en double", () => {
    expect(errs({ operator_ids: [3, 3] }).operator_ids).toBeDefined();
    expect(errs({ operator_ids: [0] }).operator_ids).toBeDefined();
  });

  it("refuse un montant par passager au-dessus du plafond mensuel", () => {
    const row = { ...valid, conducteur_montant_max_par_passager: 3, conducteur_montant_max_par_mois: 1 };
    expect(crossRuleIssues(row).map((i) => i.path)).toContain("conducteur_montant_max_par_passager");
  });

  it("refuse une éligibilité ou une liste de zones orpheline, et withoutStale les remet à null", () => {
    const stale = {
      ...valid,
      passager_eligible_gratuite: "tous",
      passager_eligibilite_reduction: "tous",
      zone_exclusion_liste: "Strasbourg",
    };
    expect(crossRuleIssues(stale).map((i) => i.path).sort()).toEqual([
      "passager_eligibilite_reduction",
      "passager_eligible_gratuite",
      "zone_exclusion_liste",
    ]);
    expect(crossRuleIssues(withoutStale(stale))).toEqual([]);
    expect(withoutStale({ ...stale, passager_gratuite: true }).passager_eligible_gratuite).toBe("tous");
  });
});
