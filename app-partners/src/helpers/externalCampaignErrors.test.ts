import { campaignErrorMessage } from "@/helpers/externalCampaignErrors";
import { describe, expect, it } from "vitest";

// Corps réels : ValidatorMiddleware -> InvalidParamsException -> formatRouteError (400, tableau de chaînes).
describe("campaignErrorMessage", () => {
  it("traduit une valeur manquante", () => {
    expect(campaignErrorMessage(400, ["date_debut : Expected a string, but received: null"])).toBe(
      "Date de début : valeur requise",
    );
    expect(campaignErrorMessage(400, ["date_debut : Expected a string, but received: undefined"])).toBe(
      "Date de début : valeur requise",
    );
  });

  it("traduit les nombres", () => {
    expect(campaignErrorMessage(400, ["budget_incitations : Expected an integer, but received: 1.5"])).toBe(
      "Budget des incitations : nombre entier attendu",
    );
    expect(
      campaignErrorMessage(400, [
        "budget_incitations : Expected a integer between `0` and `2147483647` but received `-3`",
      ]),
    ).toBe("Budget des incitations : nombre positif attendu");
  });

  it("garde une ligne par champ, la première", () => {
    expect(
      campaignErrorMessage(400, [
        'date_debut : Expected a string matching `/^\\d{4}-\\d{2}-\\d{2}$/` but received "abc"',
        "date_debut : Date invalide",
        'territory_code : Expected a string matching `/^[0-9A-Za-z]{1,20}$/` but received ""',
      ]),
    ).toBe("Date de début : date attendue (AAAA-MM-JJ)\nTerritoire : format invalide");
  });

  it("relaie un message français connu, en minuscule initiale", () => {
    expect(
      campaignErrorMessage(400, [
        "autres_informations : Les balises et les caractères de contrôle ne sont pas autorisés",
      ]),
    ).toBe("Autres informations : les balises et les caractères de contrôle ne sont pas autorisés");
  });

  it("remplace un message inconnu, même en français", () => {
    expect(campaignErrorMessage(400, ["autres_informations : Balises interdites"])).toBe(
      "Autres informations : valeur invalide",
    );
    expect(campaignErrorMessage(400, ["autres_informations : policy #12 not found"])).toBe(
      "Autres informations : valeur invalide",
    );
  });

  it("traduit tableaux, énumérations, booléens et liens", () => {
    expect(
      campaignErrorMessage(400, [
        "operator_ids : Expected a array with a length between `1` and `50` but received one with a length of `0`",
        'trajet_classe_preuve,0 : Expected one of `"A","B","C"`, but received: "Z"',
        'premiere_campagne : Expected a value of type `boolean`, but received: `"x"`',
        'lien_page_collectivite : Expected a string matching `/^https?:\\/\\/[^\\s<>"]+$/` but received "ftp://a"',
      ]),
    ).toBe(
      [
        "Opérateurs participants : au moins une valeur requise",
        "Classes de preuve acceptées : valeur non reconnue",
        "Première campagne sur ce territoire : oui ou non attendu",
        "Lien vers la page de la collectivité : adresse web attendue (https://…)",
      ].join("\n"),
    );
  });

  it("affiche une règle croisée rattachée à son champ", () => {
    expect(
      campaignErrorMessage(400, [
        "date_fin : La date de fin doit suivre la date de début",
        "conducteur_montant_max_par_passager : Renseignez au moins une incitation : montant conducteur, gratuité ou réduction du ticket",
      ]),
    ).toBe(
      [
        "Date de fin : la date de fin doit suivre la date de début",
        "Montant maximum par passager : renseignez au moins une incitation : montant conducteur, gratuité ou réduction du ticket",
      ].join("\n"),
    );
  });

  it("relaie les messages français de bornes, types, énumérations et références", () => {
    expect(
      campaignErrorMessage(400, [
        "trajet_distance_max : Doit être compris entre 1 et 300",
        "budget_incitations : Doit être compris entre 1 et 5000000000",
        "conducteur_trajets_max_par_mois : Nombre entier attendu",
        "zone_sens_des_trajets : Valeur attendue parmi : ET, OU, ET/OU",
        "operator_ids : Opérateurs inconnus : 7, 9",
        "territory_code : Code inconnu dans le référentiel géographique pour le type com",
        "date_debut : Valeur requise",
        "inconnu : Champ inconnu",
      ]),
    ).toBe(
      [
        "Distance maximale : doit être compris entre 1 et 300",
        "Budget des incitations : nombre positif attendu",
        "Trajets maximum par mois (conducteur) : nombre entier attendu",
        "Sens des trajets : valeur attendue parmi : ET, OU, ET/OU",
        "Opérateurs participants : opérateurs inconnus : 7, 9",
        "Territoire : code inconnu dans le référentiel géographique pour le type com",
        "Date de début : valeur requise",
        "Champ : champ inconnu",
      ].join("\n"),
    );
  });

  it("libellé générique pour un champ inconnu", () => {
    expect(campaignErrorMessage(400, ["nouveau_champ : Expected a string, but received: null"])).toBe(
      "Champ : valeur requise",
    );
  });

  it("relaie tel quel un message métier français (corps = chaîne)", () => {
    for (
      const msg of [
        "Vous avez déjà déclaré une campagne pour ce territoire à cette date de début",
        "Une campagne validée existe déjà pour ce territoire à cette date de début",
        "Campagne publiée : contactez l'équipe RPC pour la modifier",
      ]
    ) {
      expect(campaignErrorMessage(409, msg)).toBe(msg);
    }
    expect(campaignErrorMessage(404, "Campagne introuvable")).toBe("Campagne introuvable");
    expect(campaignErrorMessage(404, "policy #12 not found")).toBe("Élément introuvable.");
    expect(campaignErrorMessage(409, "Doublon quelconque en français")).toBe(
      "Cet élément existe déjà ou est en conflit avec un autre.",
    );
    expect(campaignErrorMessage(400, "Un texte français inconnu")).toBe(
      "La demande n'a pas pu être traitée. Vérifiez les informations saisies.",
    );
    expect(
      campaignErrorMessage(
        409,
        "Vous avez atteint la limite de 20 campagnes déclarées : supprimez-en une avant d'en créer une nouvelle",
      ),
    ).toContain("limite de 20");
    const territoire =
      "Votre territoire n'a pas d'équivalent dans le datalake : contactez l'équipe RPC pour déclarer la campagne";
    expect(campaignErrorMessage(400, territoire)).toBe(territoire);
  });

  it("garde le message fixe pour un 403 chaîne inconnu", () => {
    expect(campaignErrorMessage(403, "Invalid permissions")).toBe(
      "Vous n'avez pas les droits nécessaires pour cette action.",
    );
  });

  it("relaie le motif d'un 403 chaîne, sinon garde le message fixe", () => {
    const msg = "Campagne en lecture seule : contactez l'équipe RPC";
    expect(campaignErrorMessage(403, msg)).toBe(msg);
    const fixe = "Vous n'avez pas les droits nécessaires pour cette action.";
    expect(campaignErrorMessage(403, undefined)).toBe(fixe);
    expect(campaignErrorMessage(403, "  ")).toBe(fixe);
    expect(campaignErrorMessage(403, { message: "x" })).toBe(fixe);
  });

  it("garde le repli générique", () => {
    const fallback = "La demande n'a pas pu être traitée. Vérifiez les informations saisies.";
    expect(campaignErrorMessage(400, { error: "Bad" })).toBe(fallback);
    expect(campaignErrorMessage(400, undefined)).toBe(fallback);
    expect(campaignErrorMessage(400, ["texte libre sans chemin"])).toBe(fallback);
  });

  it("met en forme un vrai corps 400 de l'API (dédoublonné par champ)", () => {
    expect(
      campaignErrorMessage(400, [
        'territory_type : Expected one of `"com","epci"`, but received: undefined',
        'date_debut : Expected a string matching `/^\\d{4}-\\d{2}-\\d{2}$/` but received "pas-une-date"',
        "date_debut : Date invalide",
        "budget_incitations : Expected a integer between `0` and `2147483647` but received `-5`",
      ]),
    ).toBe(
      [
        "Territoire : valeur requise",
        "Date de début : date attendue (AAAA-MM-JJ)",
        "Budget des incitations : nombre positif attendu",
      ].join("\n"),
    );
  });
});
