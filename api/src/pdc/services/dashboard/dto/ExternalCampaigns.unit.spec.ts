import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertStringIncludes } from "#/lib/test/assert.ts";
import { type Struct, validate } from "#/lib/superstruct/index.ts";
import {
  CreateExternalCampaign,
  crossRuleIssues,
  ExternalCampaignId,
  ExternalCampaigns,
  OneLineText,
  RejectExternalCampaign,
  SearchExternalCampaignTerritories,
  UpdateExternalCampaign,
  ValidateExternalCampaign,
} from "./ExternalCampaigns.ts";

describe("dto/ExternalCampaigns", () => {
  // deno-lint-ignore no-explicit-any
  const failures = (payload: unknown, struct: Struct<any, any> = CreateExternalCampaign): string[] => {
    const [err] = validate(payload, struct, { coerce: true });
    return err ? err.failures().map((f) => `${f.path.join(".")} : ${f.message}`) : [];
  };

  // Montants en centimes, distances en km.
  const base = {
    territory_type: "custom",
    territory_code: "36709",
    territory_label: "PETR Alsace du Nord",
    operator_ids: [3],
    premiere_campagne: false,
    date_debut: "2026-01-01",
    date_fin: "2026-12-31",
    budget_incitations: 5000000,
    conducteur_montant_min_par_passager: 150,
    conducteur_montant_max_par_passager: 300,
    conducteur_montant_max_par_mois: 15000,
    conducteur_trajets_max_par_mois: 60,
    passager_gratuite: false,
    passager_eligible_gratuite: null,
    passager_reduction_ticket: false,
    passager_eligibilite_reduction: null,
    passager_montant_ticket: null,
    passager_trajets_max_par_mois: null,
    zone_sens_des_trajets: "OU",
    zone_exclusion: false,
    zone_exclusion_liste: null,
    autre_exclusion: null,
    trajet_distance_min: 5,
    trajet_distance_max: 80,
    trajet_classe_preuve: ["B", "C"],
    lien_page_collectivite: "https://example.org/covoiturage",
    autres_informations: null,
  };

  it("accepte une campagne complète", () => {
    assert.deepStrictEqual(failures(base), []);
    assert.deepStrictEqual(
      failures({ ...base, uuid: "8a9d2da9-39e3-4db7-be8e-12b4d2179fda" }, UpdateExternalCampaign),
      [],
    );
  });

  it("accepte une campagne sans date de fin ni montants", () => {
    assert.deepStrictEqual(
      failures({ ...base, date_fin: null, budget_incitations: null, conducteur_montant_min_par_passager: null }),
      [],
    );
  });

  it("refuse un operator_id fourni par le client", () => {
    assert.deepStrictEqual(failures({ ...base, operator_id: 3 }).length > 0, true);
  });

  it("refuse un type de territoire inconnu", () => {
    assert.deepStrictEqual(failures({ ...base, territory_type: "arr" }).length > 0, true);
  });

  it("exige au moins un opérateur", () => {
    assert.deepStrictEqual(failures({ ...base, operator_ids: [] }).length > 0, true);
  });

  it("refuse une date impossible", () => {
    assert.deepStrictEqual(failures({ ...base, date_debut: "2026-02-31" }).length > 0, true);
  });

  it("borne les montants, distances et nombres de trajets", () => {
    const bounds: [string, number][] = [
      ["budget_incitations", 5_000_000_000],
      ["conducteur_montant_min_par_passager", 2_000],
      ["conducteur_montant_max_par_passager", 2_000],
      ["conducteur_montant_max_par_mois", 100_000],
      ["conducteur_trajets_max_par_mois", 200],
      ["passager_trajets_max_par_mois", 200],
      ["trajet_distance_min", 300],
      ["trajet_distance_max", 300],
    ];
    // Champs liés mis à null (et une gratuité pour l'incitation requise) pour n'évaluer que la borne testée.
    const nulls = {
      conducteur_montant_min_par_passager: null,
      conducteur_montant_max_par_passager: null,
      conducteur_montant_max_par_mois: null,
      trajet_distance_min: null,
      trajet_distance_max: null,
      passager_gratuite: true,
      passager_eligible_gratuite: "tous",
    };
    for (const [field, max] of bounds) {
      assert.deepStrictEqual(failures({ ...base, ...nulls, [field]: max }), [], field);
      assert.deepStrictEqual(failures({ ...base, ...nulls, [field]: max + 1 }).length > 0, true, field);
    }
    assert.deepStrictEqual(
      failures({
        ...base,
        passager_reduction_ticket: true,
        passager_eligibilite_reduction: "tous",
        passager_montant_ticket: 5_000,
      }),
      [],
    );
    assert.deepStrictEqual(
      failures({
        ...base,
        passager_reduction_ticket: true,
        passager_eligibilite_reduction: "tous",
        passager_montant_ticket: 5_001,
      })
        .length > 0,
      true,
    );
  });

  it("exige un maximum d'au moins 1 quand il est renseigné", () => {
    const nulls = {
      conducteur_montant_min_par_passager: null,
      conducteur_montant_max_par_passager: null,
      conducteur_montant_max_par_mois: null,
      trajet_distance_min: null,
      trajet_distance_max: null,
      passager_gratuite: true,
      passager_eligible_gratuite: "tous",
    };
    for (
      const field of [
        "budget_incitations",
        "conducteur_montant_max_par_mois",
        "conducteur_trajets_max_par_mois",
        "passager_trajets_max_par_mois",
        "trajet_distance_max",
      ]
    ) {
      assert.deepStrictEqual(failures({ ...base, ...nulls, [field]: 1 }), [], field);
      assert.deepStrictEqual(failures({ ...base, ...nulls, [field]: 0 }), [
        `${field} : Doit être compris entre 1 et ${
          {
            budget_incitations: 5000000000,
            conducteur_montant_max_par_mois: 100000,
            trajet_distance_max: 300,
          }[field] ?? 200
        }`,
      ], field);
      accepts({ ...nulls, [field]: null });
    }
    accepts({ ...nulls, conducteur_montant_max_par_passager: 0 });
  });

  it("limite la durée à 5 ans", () => {
    assert.deepStrictEqual(failures({ ...base, date_debut: "2010-01-01", date_fin: "2015-01-01" }), []);
    assert.deepStrictEqual(failures({ ...base, date_debut: "2010-01-01", date_fin: "2015-01-02" }).length > 0, true);
  });

  it("n'accepte un montant de ticket que si la réduction est cochée", () => {
    assert.deepStrictEqual(failures({ ...base, passager_montant_ticket: 300 }).length > 0, true);
    assert.deepStrictEqual(
      failures({
        ...base,
        passager_reduction_ticket: true,
        passager_eligibilite_reduction: "tous",
        passager_montant_ticket: 300,
      }),
      [],
    );
  });

  it("refuse un montant négatif ou décimal (centimes entiers)", () => {
    assert.deepStrictEqual(failures({ ...base, budget_incitations: -1 }).length > 0, true);
    assert.deepStrictEqual(failures({ ...base, budget_incitations: 10.5 }).length > 0, true);
  });

  it("refuse une fin avant le début", () => {
    assert.deepStrictEqual(failures({ ...base, date_fin: "2025-12-31" }).length > 0, true);
  });

  it("refuse un montant min conducteur supérieur au max", () => {
    assert.deepStrictEqual(
      failures({ ...base, conducteur_montant_min_par_passager: 400, conducteur_montant_max_par_passager: 300 })
        .length > 0,
      true,
    );
  });

  it("refuse une distance min supérieure à la max", () => {
    assert.deepStrictEqual(failures({ ...base, trajet_distance_min: 90 }).length > 0, true);
  });

  it("exige l'éligibilité quand la gratuité ou la réduction est cochée", () => {
    assert.deepStrictEqual(failures({ ...base, passager_gratuite: true }).length > 0, true);
    assert.deepStrictEqual(failures({ ...base, passager_gratuite: true, passager_eligible_gratuite: "tous" }), []);
    assert.deepStrictEqual(failures({ ...base, passager_reduction_ticket: true }).length > 0, true);
  });

  it("exige la liste des zones quand une exclusion est cochée", () => {
    assert.deepStrictEqual(failures({ ...base, zone_exclusion: true }).length > 0, true);
    assert.deepStrictEqual(failures({ ...base, zone_exclusion: true, zone_exclusion_liste: "Strasbourg" }), []);
  });

  it("exige au moins une classe de preuve valide", () => {
    assert.deepStrictEqual(failures({ ...base, trajet_classe_preuve: [] }).length > 0, true);
    assert.deepStrictEqual(failures({ ...base, trajet_classe_preuve: ["D"] }).length > 0, true);
  });

  it("refuse un lien qui n'est pas en https", () => {
    assert.deepStrictEqual(failures({ ...base, lien_page_collectivite: "javascript:alert(1)" }).length > 0, true);
  });

  it("refuse les liens Markdown à schéma dangereux dans les champs texte libres", () => {
    for (const field of ["autres_informations", "autre_exclusion"]) {
      for (
        const link of ["[a](javascript:alert(1))", "[a]( JavaScript:x)", "[a](data:text/html,x)", "[a](VBScript:x)"]
      ) {
        assert.deepStrictEqual(
          failures({ ...base, [field]: `voir ${link}` }),
          [`${field} : Les liens javascript:, data: et vbscript: sont interdits`],
          `${field} ${link}`,
        );
      }
    }
    assert.deepStrictEqual(
      failures({ ...base, zone_exclusion: true, zone_exclusion_liste: "[a]: javascript:x" }),
      ["zone_exclusion_liste : Les liens javascript:, data: et vbscript: sont interdits"],
    );
    assert.deepStrictEqual(failures({ ...base, autres_informations: "[a](https://example.org) et data: brut" }), []);
  });

  it("ne renvoie qu'une erreur pour une date impossible", () => {
    assert.deepStrictEqual(failures({ ...base, date_fin: "2026-02-30" }), ["date_fin : Date invalide"]);
    assert.deepStrictEqual(failures({ ...base, date_debut: "2026-02-30" }), ["date_debut : Date invalide"]);
    assert.deepStrictEqual(crossRuleIssues({ date_debut: "2026-02-30", date_fin: "2020-01-01" }), []);
  });

  it("refuse un uuid contenant un octet nul", () => {
    assert.deepStrictEqual(failures({ uuid: "\u0000" }, ExternalCampaignId), [
      "uuid : Identifiant invalide (UUID attendu)",
    ]);
  });

  it("refuse les balises dans les champs texte", () => {
    assert.deepStrictEqual(failures({ ...base, autres_informations: "<script>" }).length > 0, true);
  });

  it("convertit l'opérateur ou le territoire simulé reçu en query string", () => {
    const [error, value] = validate({ operator_id: "101", territory_id: "7" }, ExternalCampaigns, { coerce: true });
    assert.deepStrictEqual(error, undefined);
    assert.deepStrictEqual(value, { operator_id: 101, territory_id: 7 });
  });

  it("accepte un territory_id optionnel à la création, coercé en nombre", () => {
    assert.deepStrictEqual(failures({ ...base, territory_id: "7" }), []);
    assert.deepStrictEqual(failures(base), []);
  });

  it("identifie une campagne par son uuid public, pas par l'id interne", () => {
    const uuid = "8a9d2da9-39e3-4db7-be8e-12b4d2179fda";
    assert.deepStrictEqual(failures({ uuid }, ExternalCampaignId), []);
    assert.deepStrictEqual(failures({ id: 12 }, ExternalCampaignId).length > 0, true);
    assert.deepStrictEqual(failures({ uuid: "12" }, ExternalCampaignId).length > 0, true);
    assert.deepStrictEqual(failures({ ...base, id: 12 }, UpdateExternalCampaign).length > 0, true);
    assert.deepStrictEqual(failures({ uuid }, ExternalCampaigns), []);
  });

  // Valeur coercée (normalisation) ou undefined si refusée.
  const parsed = (payload: unknown) => {
    const [err, value] = validate(payload, CreateExternalCampaign, { coerce: true });
    return err ? undefined : value;
  };
  const rejects = (patch: Record<string, unknown>) => failures({ ...base, ...patch }).length > 0;
  const accepts = (patch: Record<string, unknown>) => assert.deepStrictEqual(failures({ ...base, ...patch }), []);
  const year = new Date().getUTCFullYear();

  describe("années", () => {
    it("borne les dates de 2010 à l'année courante + 2", () => {
      accepts({ date_debut: `${year + 2}-01-01`, date_fin: `${year + 2}-12-31` });
      accepts({ date_debut: "2010-01-01", date_fin: "2012-12-31" });
      for (
        const date_debut of ["0000-01-01", "0001-01-01", "1900-01-01", "2009-12-31", `${year + 3}-01-01`, "9999-12-31"]
      ) {
        assert.deepStrictEqual(rejects({ date_debut, date_fin: null }), true, date_debut);
      }
      assert.deepStrictEqual(rejects({ date_fin: "0000-01-01" }), true);
    });

    it("borne date_fin à l'année courante + 2 + 5, la durée fait le reste", () => {
      accepts({ date_debut: `${year}-09-01`, date_fin: `${year + 3}-08-31` });
      accepts({ date_debut: `${year + 2}-01-01`, date_fin: `${year + 7}-01-01` });
      assert.deepStrictEqual(rejects({ date_debut: `${year + 2}-01-01`, date_fin: `${year + 7}-01-02` }), true);
      assert.deepStrictEqual(rejects({ date_debut: `${year}-01-01`, date_fin: `${year + 8}-01-01` }), true);
      assert.deepStrictEqual(rejects({ date_debut: `${year + 2}-12-31`, date_fin: `${year + 8}-01-01` }), true);
    });
  });

  describe("temps de traitement des textes", () => {
    const hostile = ["x" + " ".repeat(2_000_000) + "x", "\n".repeat(2_000_000), "- ".repeat(1_000_000)];
    for (const field of ["zone_exclusion_liste", "autre_exclusion", "autres_informations", "rejection_reason"]) {
      it(`refuse vite un ${field} pathologique de 2 Mo`, () => {
        for (const v of hostile) {
          const start = performance.now();
          assert.deepStrictEqual(
            field === "rejection_reason"
              ? validate(v, OneLineText(500), { coerce: true })[0] !== undefined
              : rejects({ [field]: v, zone_exclusion: field === "zone_exclusion_liste" }),
            true,
          );
          const elapsed = performance.now() - start;
          assert.deepStrictEqual(elapsed < 200, true, `${field} : ${Math.round(elapsed)} ms`);
        }
      });
    }
  });

  describe("liste paginée", () => {
    const list = (payload: unknown) => failures(payload, ExternalCampaigns);
    it("accepte limit de 1 à 200 et offset positif ou nul, reçus en texte", () => {
      const [, value] = validate({ limit: "200", offset: "0" }, ExternalCampaigns, { coerce: true });
      assert.deepStrictEqual(value?.limit, 200);
      assert.deepStrictEqual(value?.offset, 0);
      assert.deepStrictEqual(list({}), []);
    });
    it("refuse limit hors bornes et offset négatif ou non numérique", () => {
      for (const limit of ["0", "201", "-1", "abc", "1.5"]) {
        assert.deepStrictEqual(list({ limit }).length > 0, true, limit);
      }
      for (const offset of ["-1", "abc", "1.5"]) assert.deepStrictEqual(list({ offset }).length > 0, true, offset);
    });
  });

  describe("validation par l'équipe RPC", () => {
    const uuid = "8a9d2da9-39e3-4db7-be8e-12b4d2179fda";
    it("exige l'uuid et la date de dernière modification lue", () => {
      assert.deepStrictEqual(failures({ uuid, updated_at: "2026-12-07T10:00:00.123Z" }, ValidateExternalCampaign), []);
      assert.deepStrictEqual(failures({ uuid }, ValidateExternalCampaign).length > 0, true);
      assert.deepStrictEqual(failures({ uuid, updated_at: "hier" }, ValidateExternalCampaign).length > 0, true);
    });
  });

  describe("puces et « + de »", () => {
    const multi = (autres_informations: string) => parsed({ ...base, autres_informations })?.autres_informations;
    it("réécrit « + de » et « + d' » en début de ligne en « plus de » et « plus d' »", () => {
      assert.deepStrictEqual(multi("+ de 18 ans"), "plus de 18 ans");
      assert.deepStrictEqual(multi("+ d'infos"), "plus d'infos");
      assert.deepStrictEqual(multi("+ d’infos"), "plus d'infos");
      assert.deepStrictEqual(multi("Cibles\n+ de 18 ans"), "Cibles\nplus de 18 ans");
    });
    it("réécrit « + de » sans tenir compte de la casse ni du nombre d'espaces", () => {
      assert.deepStrictEqual(multi("+ DE 18 ans"), "plus DE 18 ans");
      assert.deepStrictEqual(multi("+  de 18 ans"), "plus de 18 ans");
      assert.deepStrictEqual(multi("+   D'infos"), "plus D'infos");
    });
    it("laisse inchangé un « + de » en milieu de ligne", () => {
      assert.deepStrictEqual(multi("pour les + de 18 ans"), "pour les + de 18 ans");
    });
    it("réécrit les autres puces en « * »", () => {
      assert.deepStrictEqual(multi("+ item"), "* item");
      assert.deepStrictEqual(multi("- item"), "* item");
      assert.deepStrictEqual(multi("+ des items"), "* des items");
    });
  });

  describe("territoire", () => {
    it("passe le code en majuscules : 2a et 2A sont la même clé d'unicité", () => {
      assert.deepStrictEqual(
        parsed({ ...base, territory_type: "com", territory_code: "2a004" })?.territory_code,
        "2A004",
      );
      assert.deepStrictEqual(
        parsed({ ...base, territory_type: "country", territory_code: "xxxxx" })?.territory_code,
        "XXXXX",
      );
    });
    it("valide le code selon le type", () => {
      accepts({ territory_type: "com", territory_code: "01053" });
      accepts({ territory_type: "epci", territory_code: "200075372" });
      accepts({ territory_type: "aom", territory_code: "200075372" });
      accepts({ territory_type: "dep", territory_code: "2B" });
      accepts({ territory_type: "dep", territory_code: "971" });
      accepts({ territory_type: "reg", territory_code: "11" });
      accepts({ territory_type: "country", territory_code: "XXXXX" });
      accepts({ territory_type: "country", territory_code: "99135" });
      for (
        const [territory_type, territory_code] of [
          ["com", "1053"],
          ["com", "ZZZZ"],
          ["com", "200075372"],
          ["epci", "0200075372"],
          ["epci", "ZZZZ"],
          ["dep", "1"],
          ["dep", "001"],
          ["reg", "011"],
          ["country", "36709"],
          ["country", "xxxx1"],
          ["custom", "036709"],
          ["custom", "ABC"],
          ["custom", "0"],
          ["custom", "1234567890"],
        ]
      ) {
        assert.deepStrictEqual(
          rejects({ territory_type, territory_code }),
          true,
          `${territory_type} ${territory_code}`,
        );
      }
    });
    it("refuse les chiffres pleine chasse, arabes et les caractères de casse spéciale", () => {
      for (const territory_code of ["２Ａ", "٢٠٠", "ſ", "ı", "1053\n", "10 53"]) {
        assert.deepStrictEqual(rejects({ territory_type: "com", territory_code }), true, territory_code);
      }
    });
  });

  describe("texte d'une ligne (motif de refus)", () => {
    const line = (v: unknown) => {
      const [err, value] = validate(v, OneLineText(256), { coerce: true });
      return err ? undefined : value;
    };
    const lineFails = (v: unknown) => line(v) === undefined;
    it("normalise : NFC, apostrophe, guillemets, tirets, points de suspension, espaces", () => {
      assert.deepStrictEqual(line("  Cote  d’Or  "), "Cote d'Or");
      assert.deepStrictEqual(line("Cafe\u0301"), "Caf\u00e9");
      assert.deepStrictEqual(line("CC Terre\u00a0\u2013 Sud"), "CC Terre - Sud");
      assert.deepStrictEqual(line("“Bonjour” „monde″ …"), '"Bonjour" "monde" ...');
    });
    it("accepte lettres françaises, chiffres et ponctuation courante", () => {
      assert.deepStrictEqual(
        line('CC du Pays d\'Œuvre (Haut-Rhin) - Saint-Étienne, «Est» & Cie. : 50 % ; 12° "x"'),
        'CC du Pays d\'Œuvre (Haut-Rhin) - Saint-Étienne, «Est» & Cie. : 50 % ; 12° "x"',
      );
    });
    it("refuse le reste : contrôles, invisibles, bidi, emoji, formules, Markdown", () => {
      for (
        const v of [
          "a\nb",
          "a\tb",
          "a\u0000b",
          "a\u0085b",
          "a\u200bb",
          "\ufeffa",
          "a\u202eb",
          "a\u2066b",
          "a\u2028b",
          "a\ufffeb",
          "a\ud800b",
          "a\ufff9b",
          "a\u{e0001}b",
          "a\u115fb",
          "\u{1F600}",
          "=1+1",
          "+33",
          "@a",
          "-2+3",
          "<b>",
          "a>b",
          "*a*",
          "[a](b)",
          "a`b",
          "a\\b",
          "a|b",
          "Ａ",
          "①",
          "ß\u030a\u0338",
          "",
          "   ",
          "x".repeat(257),
        ]
      ) assert.deepStrictEqual(lineFails(v), true, JSON.stringify(v));
    });
    it("indique le caractère refusé", () => {
      assertStringIncludes(failures("a\u200bb", OneLineText(256)).join(), "U+200B");
    });
    it("exige un motif pour refuser une campagne, 500 caractères au plus", () => {
      const uuid = "8a9d2da9-39e3-4db7-be8e-12b4d2179fda";
      const updated_at = "2026-12-07T10:00:00.123Z";
      assert.deepStrictEqual(
        failures({ uuid, updated_at, rejection_reason: "Doublon de la campagne 12" }, RejectExternalCampaign),
        [],
      );
      assert.deepStrictEqual(failures({ uuid, updated_at }, RejectExternalCampaign), [
        "rejection_reason : Valeur requise",
      ]);
      assert.deepStrictEqual(
        failures({ uuid, updated_at, rejection_reason: "x".repeat(501) }, RejectExternalCampaign).length,
        1,
      );
      assert.deepStrictEqual(
        failures({ uuid, updated_at, rejection_reason: "a\nb" }, RejectExternalCampaign).length,
        1,
      );
    });
  });

  describe("territory_label", () => {
    it("est facultatif et ignoré, sans validation stricte", () => {
      const { territory_label: _, ...withoutLabel } = base;
      assert.deepStrictEqual(failures(withoutLabel), []);
      assert.deepStrictEqual(failures({ ...base, territory_label: "a\u200bb" }), []);
      assert.deepStrictEqual(failures({ ...base, territory_label: 12 }), []);
    });
  });

  describe("texte multiligne (descriptions)", () => {
    const fieldsText = ["autre_exclusion", "autres_informations"] as const;
    it("normalise : \\r\\n en \\n, 2 sauts de ligne au plus, trim, NFC", () => {
      for (const f of fieldsText) {
        assert.deepStrictEqual(parsed({ ...base, [f]: " a\r\nb\r\n\r\n\r\n\rc \n" })?.[f], "a\nb\n\nc");
      }
      assert.deepStrictEqual(parsed({ ...base, autres_informations: "   " })?.autres_informations, null);
    });
    it("accepte le Markdown courant et réécrit les puces « - » / « + » en « * » (open data)", () => {
      for (const f of fieldsText) {
        assert.deepStrictEqual(
          parsed({
            ...base,
            [f]: '- Jeunes (18-25 ans)\n+ **Étudiants** : 50 % > 3 € ?\n# Titre !\n[lien](x) `code` _a_ ; "b"=c',
          })?.[f],
          '* Jeunes (18-25 ans)\n* **Étudiants** : 50 % > 3 € ?\n# Titre !\n[lien](x) `code` _a_ ; "b"=c',
        );
      }
    });
    it("refuse un premier caractère de formule (open data)", () => {
      for (const f of fieldsText) {
        for (const v of ["=1+1", "-1+2", "+33", "=HYPERLINK(x)", "  -2"]) {
          assert.deepStrictEqual(rejects({ [f]: v }), true, v);
        }
      }
    });
    it("refuse < et les caractères hors liste", () => {
      for (const f of ["zone_exclusion_liste", ...fieldsText]) {
        for (
          const v of [
            "<b>",
            "a\tb",
            "a\u0000b",
            "a\u0085b",
            "a\u200bb",
            "a\u202eb",
            "a\u2028b",
            "a\ufffeb",
            "a\ud800b",
            "\u{1F600}",
            "@moi",
            "a|b",
            "a{b}",
            "a\\b",
            "a~b",
            "a$b",
            "\u2044",
            "\u3164",
          ]
        ) {
          assert.deepStrictEqual(
            rejects({ zone_exclusion: f === "zone_exclusion_liste", [f]: v }),
            true,
            `${f} ${JSON.stringify(v)}`,
          );
        }
      }
    });
    it("borne la longueur à 2000 caractères après normalisation", () => {
      accepts({ autres_informations: "x".repeat(2000) });
      assert.deepStrictEqual(rejects({ autres_informations: "x".repeat(2001) }), true);
    });
  });

  describe("lien", () => {
    it("accepte une URL ASCII RFC 3986 avec nom de domaine", () => {
      accepts({ lien_page_collectivite: "https://www.exemple.fr/covoiturage?a=1&b=%C3%A9#haut" });
      accepts({ lien_page_collectivite: "https://xn--e1afmkfd.xn--p1ai/" });
      accepts({ lien_page_collectivite: null });
    });
    it("refuse le reste", () => {
      for (
        const lien_page_collectivite of [
          "",
          "https://",
          "http://a",
          "https://a",
          "https://localhost/",
          "https://127.0.0.1/",
          "https://[::1]/",
          "https://user:pass@example.org",
          "https://@example.org",
          "https://example.org/\u0000",
          "https://example.org/%00",
          "https://example.org/%zz",
          "https://example.org/é",
          "https://пример.рф",
          "https://example.org/\u200b",
          "https://example.org/\u2028",
          "https://example.org/ a",
          "https://example.org/'",
          "https://example.org/`",
          "https://example.org/\\",
          "https://\\\\example.org",
          "https://example.org/<",
          "javascript:alert(1)",
          "ftp://example.org",
          '=HYPERLINK("https://x")',
          "https://example.org/" + "a".repeat(500),
        ]
      ) assert.deepStrictEqual(rejects({ lien_page_collectivite }), true, JSON.stringify(lien_page_collectivite));
    });
  });

  describe("tableaux", () => {
    it("refuse les opérateurs en double, l'opérateur 0 et plus de 50 opérateurs", () => {
      assert.deepStrictEqual(rejects({ operator_ids: [3, 3] }), true);
      assert.deepStrictEqual(rejects({ operator_ids: [0] }), true);
      assert.deepStrictEqual(rejects({ operator_ids: Array.from({ length: 51 }, (_, i) => i + 1) }), true);
      accepts({ operator_ids: [1, 2, 3] });
    });
    it("refuse une classe de preuve en double", () => {
      assert.deepStrictEqual(rejects({ trajet_classe_preuve: ["A", "A", "A"] }), true);
      assert.deepStrictEqual(rejects({ trajet_classe_preuve: ["B", "B"] }), true);
      accepts({ trajet_classe_preuve: ["C", "B", "A"] });
    });
  });

  describe("règles croisées", () => {
    it("refuse un montant par passager au-dessus du plafond mensuel", () => {
      assert.deepStrictEqual(
        rejects({ conducteur_montant_max_par_passager: 300, conducteur_montant_max_par_mois: 100 }),
        true,
      );
      assert.deepStrictEqual(
        rejects({
          conducteur_montant_min_par_passager: 150,
          conducteur_montant_max_par_passager: null,
          conducteur_montant_max_par_mois: 100,
        }),
        true,
      );
      accepts({ conducteur_montant_max_par_passager: 300, conducteur_montant_max_par_mois: 300 });
      accepts({ conducteur_montant_max_par_passager: 300, conducteur_montant_max_par_mois: null });
    });
    it("exige des éligibilités et une liste de zones nulles quand le booléen associé est faux", () => {
      assert.deepStrictEqual(rejects({ passager_gratuite: false, passager_eligible_gratuite: "tous" }), true);
      assert.deepStrictEqual(
        rejects({ passager_reduction_ticket: false, passager_eligibilite_reduction: "tous" }),
        true,
      );
      assert.deepStrictEqual(rejects({ zone_exclusion: false, zone_exclusion_liste: "Strasbourg" }), true);
      accepts({ passager_gratuite: true, passager_eligible_gratuite: "tous" });
    });
    it("refuse une liste de zones qui se réduit à rien après normalisation", () => {
      assert.deepStrictEqual(rejects({ zone_exclusion: true, zone_exclusion_liste: " \n " }), true);
      assert.deepStrictEqual(rejects({ zone_exclusion: true, zone_exclusion_liste: "\u200b" }), true);
      assert.deepStrictEqual(rejects({ zone_exclusion: true, zone_exclusion_liste: "\u00a0" }), true);
    });
    it("garde les mêmes règles à la mise à jour", () => {
      const uuid = "8a9d2da9-39e3-4db7-be8e-12b4d2179fda";
      assert.deepStrictEqual(
        failures({ ...base, uuid, autres_informations: "a\u200bb" }, UpdateExternalCampaign).length > 0,
        true,
      );
      assert.deepStrictEqual(
        failures({ ...base, uuid, date_debut: "0000-01-01" }, UpdateExternalCampaign).length > 0,
        true,
      );
    });
  });

  describe("règles croisées, remontées au champ porteur", () => {
    it("renvoie toutes les règles en échec, pas la première", () => {
      assert.deepStrictEqual(
        failures({
          ...base,
          date_fin: "2025-01-01",
          trajet_distance_min: 90,
          passager_gratuite: true,
          zone_exclusion: true,
          territory_type: "epci",
          territory_code: "123",
        }).sort(),
        [
          "date_fin : La date de fin doit suivre la date de début",
          "passager_eligible_gratuite : Précisez qui bénéficie de la gratuité",
          "territory_code : Code invalide pour ce type de territoire",
          "trajet_distance_min : La distance minimale dépasse la maximale",
          "zone_exclusion_liste : Listez les zones exclues",
        ],
      );
    });
    it("refuse 99100 pour un pays : la France se déclare avec XXXXX", () => {
      const france = (territory_code: string) =>
        failures({ ...base, territory_type: "country", territory_code }, CreateExternalCampaign);
      assert.deepStrictEqual(france("99100"), [
        "territory_code : La France entière se déclare avec le code XXXXX, pas 99100",
      ]);
      assert.deepStrictEqual(france("XXXXX"), []);
      assert.deepStrictEqual(france("99135"), []);
    });
    it("renvoie les règles croisées même quand d'autres champs sont invalides", () => {
      assert.deepStrictEqual(
        failures({ ...base, budget_incitations: -1, date_fin: "2025-01-01" }).sort(),
        [
          "budget_incitations : Doit être compris entre 1 et 5000000000",
          "date_fin : La date de fin doit suivre la date de début",
        ],
      );
    });
    it("ne plante pas sur des types inattendus", () => {
      for (
        const patch of [
          { date_debut: 20260101 },
          { date_debut: null, date_fin: "2026-01-01" },
          { territory_code: 5 },
          { territory_type: ["com"] },
          { conducteur_montant_min_par_passager: "150" },
          { zone_exclusion_liste: 3, zone_exclusion: true },
          { passager_gratuite: "oui" },
        ]
      ) {
        assert.deepStrictEqual(failures({ ...base, ...patch }).length > 0, true, JSON.stringify(patch));
      }
      assert.deepStrictEqual(crossRuleIssues({ date_debut: 1, date_fin: {}, zone_exclusion_liste: [] }), []);
    });
    it("exige au moins une incitation", () => {
      const none = {
        conducteur_montant_min_par_passager: null,
        conducteur_montant_max_par_passager: null,
        passager_gratuite: false,
        passager_reduction_ticket: false,
        passager_eligibilite_reduction: null,
        passager_eligible_gratuite: null,
        passager_montant_ticket: null,
      };
      assert.deepStrictEqual(
        failures({ ...base, ...none }),
        [
          "conducteur_montant_max_par_passager : Renseignez au moins une incitation : montant conducteur, gratuité ou réduction du ticket",
        ],
      );
      const message =
        "conducteur_montant_max_par_passager : Renseignez au moins une incitation : montant conducteur, gratuité ou réduction du ticket";
      for (const zeros of [{ min: 0, max: 0 }, { min: 0, max: null }, { min: null, max: 0 }]) {
        assert.deepStrictEqual(
          failures({
            ...base,
            ...none,
            conducteur_montant_min_par_passager: zeros.min,
            conducteur_montant_max_par_passager: zeros.max,
          }),
          [message],
          JSON.stringify(zeros),
        );
      }
      accepts({ ...none, conducteur_montant_min_par_passager: 100 });
      accepts({ ...none, conducteur_montant_min_par_passager: 0, conducteur_montant_max_par_passager: 100 });
      accepts({ ...none, conducteur_montant_max_par_passager: 100 });
      accepts({ ...none, passager_gratuite: true, passager_eligible_gratuite: "tous" });
      accepts({ ...none, passager_reduction_ticket: true, passager_eligibilite_reduction: "tous" });
    });
  });

  describe("messages en français", () => {
    it("francise bornes, types, énumérations, listes et champs inconnus", () => {
      assert.deepStrictEqual(failures({ ...base, budget_incitations: 1.5 }), [
        "budget_incitations : Nombre entier attendu",
      ]);
      assert.deepStrictEqual(failures({ ...base, budget_incitations: "12" }), [
        "budget_incitations : Nombre entier attendu",
      ]);
      assert.deepStrictEqual(failures({ ...base, trajet_distance_max: 301 }), [
        "trajet_distance_max : Doit être compris entre 1 et 300",
      ]);
      assert.deepStrictEqual(failures({ ...base, territory_type: "arr" }), [
        "territory_type : Valeur attendue parmi : com, epci, aom, dep, reg, country, custom",
      ]);
      assert.deepStrictEqual(failures({ ...base, zone_sens_des_trajets: "X" }), [
        "zone_sens_des_trajets : Valeur attendue parmi : ET, OU, ET/OU",
      ]);
      assert.deepStrictEqual(failures({ ...base, premiere_campagne: "x" }), [
        "premiere_campagne : Booléen attendu (true ou false)",
      ]);
      assert.deepStrictEqual(failures({ ...base, operator_ids: [] }), [
        "operator_ids : Entre 1 et 50 éléments attendus",
      ]);
      assert.deepStrictEqual(failures({ ...base, operator_ids: [1, 1] }), ["operator_ids : Doublons interdits"]);
      assert.deepStrictEqual(failures({ ...base, trajet_classe_preuve: ["Z"] }), [
        "trajet_classe_preuve.0 : Valeur attendue parmi : A, B, C",
      ]);
      assert.deepStrictEqual(failures({ ...base, date_debut: "demain" }), [
        "date_debut : Date attendue au format AAAA-MM-JJ",
      ]);
      assert.deepStrictEqual(failures({ ...base, date_debut: null }), ["date_debut : Valeur requise"]);
      assert.deepStrictEqual(failures({ ...base, extra: 1 }), ["extra : Champ inconnu"]);
      assert.deepStrictEqual(failures({ ...base, lien_page_collectivite: 3 }), [
        "lien_page_collectivite : Texte attendu",
      ]);
      assert.deepStrictEqual(failures("x"), [" : Objet attendu"]);
      const { date_debut: _, ...missing } = base;
      assert.deepStrictEqual(failures(missing), ["date_debut : Valeur requise"]);
      assert.deepStrictEqual(failures({ uuid: "12" }, ExternalCampaignId), [
        "uuid : Identifiant invalide (UUID attendu)",
      ]);
    });
  });

  describe("identifiants reçus en texte", () => {
    it("refuse en 400 un territory_id ou operator_id non numérique, négatif ou nul", () => {
      for (const territory_id of ["abc", "7abc", "-1", "", "0", "1e3", "٧", "7.9", " 7", "2147483648"]) {
        assert.deepStrictEqual(rejects({ territory_id }), true, territory_id);
      }
      assert.deepStrictEqual(failures({ operator_id: "abc" }, ExternalCampaigns).length > 0, true);
      accepts({ territory_id: "7" });
    });
  });

  describe("recherche de territoires", () => {
    const search = (query: Record<string, unknown>) => {
      const [err, value] = validate(query, SearchExternalCampaignTerritories, { coerce: true });
      return { failures: err ? err.failures().map((f) => `${f.path.join(".")} : ${f.message}`) : [], value };
    };

    it("q seul suffit, nettoyé des espaces en bordure", () => {
      assert.deepStrictEqual(search({ q: "  saint-étienne " }).value, { q: "saint-étienne" });
    });

    it("q : 2 à 64 caractères, après nettoyage", () => {
      assert.deepStrictEqual(search({}).failures, ["q : Valeur requise"]);
      assert.deepStrictEqual(search({ q: "a" }).failures, ["q : Entre 2 et 64 caractères attendus"]);
      assert.deepStrictEqual(search({ q: "  a  " }).failures, ["q : Entre 2 et 64 caractères attendus"]);
      assert.deepStrictEqual(search({ q: "ab" }).failures, []);
      assert.deepStrictEqual(search({ q: "a".repeat(64) }).failures, []);
      assert.deepStrictEqual(search({ q: "a".repeat(65) }).failures, ["q : Entre 2 et 64 caractères attendus"]);
      assert.deepStrictEqual(search({ q: "a".repeat(100_000) }).failures, ["q : Entre 2 et 64 caractères attendus"]);
    });

    it("q : pas de caractère de contrôle", () => {
      assert.deepStrictEqual(search({ q: "ab\u0000cd" }).failures, ["q : Caractère de contrôle interdit"]);
    });

    it("type : liste séparée par des virgules, valeurs connues seulement", () => {
      assert.deepStrictEqual(search({ q: "ab", type: "com,epci" }).value?.type, ["com", "epci"]);
      assert.deepStrictEqual(search({ q: "ab", type: "custom" }).value?.type, ["custom"]);
      assert.deepStrictEqual(search({ q: "ab", type: ["com", "aom"] }).value?.type, ["com", "aom"]);
      assert.deepStrictEqual(search({ q: "ab", type: "commune" }).failures, [
        "type.0 : Valeur attendue parmi : com, epci, aom, dep, reg, country, custom",
      ]);
      assert.deepStrictEqual(search({ q: "ab", type: "" }).failures.length, 1);
      assert.deepStrictEqual(search({ q: "ab", type: "com," }).failures.length, 1);
    });

    it("limit entre 1 et 100, offset entre 0 et 10000", () => {
      assert.deepStrictEqual(search({ q: "ab", limit: "100", offset: "10000" }).value, {
        q: "ab",
        limit: 100,
        offset: 10000,
      });
      assert.deepStrictEqual(search({ q: "ab", limit: "0" }).failures, ["limit : Doit être compris entre 1 et 100"]);
      assert.deepStrictEqual(search({ q: "ab", limit: "101" }).failures, ["limit : Doit être compris entre 1 et 100"]);
      assert.deepStrictEqual(search({ q: "ab", offset: "10001" }).failures, [
        "offset : Doit être compris entre 0 et 10000",
      ]);
      assert.deepStrictEqual(search({ q: "ab", offset: "-1" }).failures.length, 1);
      assert.deepStrictEqual(search({ q: "ab", limit: "abc" }).failures.length, 1);
    });

    it("refuse un paramètre inconnu", () => {
      assert.deepStrictEqual(search({ q: "ab", page: 2 }).failures, ["page : Champ inconnu"]);
    });
  });
});
