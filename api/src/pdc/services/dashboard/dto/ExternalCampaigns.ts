import { any, coerce, type Infer, nullable, optional, refine, string } from "@/lib/superstruct/index.ts";
import {
  frArray,
  frBoolean,
  frEnum,
  frInteger,
  frObject,
  frString,
} from "#/pdc/services/dashboard/dto/frenchStructs.ts";

export const EXTERNAL_CAMPAIGN_STATUSES = ["draft", "validated", "published", "rejected"] as const;
export const TERRITORY_TYPES = ["com", "epci", "aom", "dep", "reg", "country", "custom"] as const;
const TerritoryType = frEnum(TERRITORY_TYPES);
const Eligibilite = frEnum(["tous", "jeunes_18_25", "demandeurs_emploi", "mineurs", "autre"]);
const MAX_INT = 2147483647;
const UUID_RE = /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;
const Uuid = refine(frString(), "uuid", (v) => UUID_RE.test(v) || "Identifiant invalide (UUID attendu)");

// Années plausibles pour une campagne : 2010 à l'année courante + 2 (calculée à chaque validation).
const MIN_YEAR = 2010;
const MAX_START_OFFSET = 2;
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
// Chaîne AAAA-MM-JJ (comparable telle quelle).
// Aller-retour : refuse les dates impossibles (2026-02-31) et l'année 0000 que Postgres rejetterait en 500.
// La borne de date_fin ajoute la durée maximale : la règle croisée tranche ensuite.
const isCalendarDate = (v: string) => {
  const d = new Date(`${v}T00:00:00Z`);
  return !Number.isNaN(d.getTime()) && d.toISOString().slice(0, 10) === v;
};
const IsoDate = (maxOffset: number) =>
  refine(frString(), "iso_date", (v) => {
    if (!DATE_RE.test(v)) return "Date attendue au format AAAA-MM-JJ";
    if (!isCalendarDate(v)) return "Date invalide";
    const d = new Date(`${v}T00:00:00Z`);
    const maxYear = new Date().getUTCFullYear() + maxOffset;
    return (d.getUTCFullYear() >= MIN_YEAR && d.getUTCFullYear() <= maxYear) ||
      `Année comprise entre ${MIN_YEAR} et ${maxYear}`;
  });
// Bornes métier (montants en centimes, distances en km).
export const LIMITS = {
  distance: 300,
  montantParPassager: 2_000,
  montantParMois: 100_000,
  trajetsParMois: 200,
  montantTicket: 5_000,
  budget: 5_000_000_000,
  dureeMaxAnnees: 5,
  campagnesParAuteur: 200,
  liste: 200,
  motifRefus: 500,
} as const;

// Recherche de territoires : q en nombre de caractères, limit/offset en lignes.
export const SEARCH_LIMITS = { qMin: 2, qMax: 64, limitDefault: 20, limitMax: 100, offsetMax: 10_000 } as const;
const StartDate = IsoDate(MAX_START_OFFSET);
const EndDate = IsoDate(MAX_START_OFFSET + LIMITS.dureeMaxAnnees);
// Un « max » renseigné vaut au moins 1 : 0 n'a pas de sens métier.
const Bounded = (max: number, min = 0) => nullable(frInteger(min, max));

// Texte libre en liste blanche (open data) : refus explicite, jamais de suppression silencieuse.
// Apostrophe, guillemets et tirets typographiques sont normalisés (une seule graphie en base et dans les CSV).
// Le `"` est accepté en une ligne comme dans les descriptions : ni caractère de formule, ni risque d'injection
// (requêtes paramétrées, rendu échappé, CSV protégé par guillemets).
const ACCENTS = "àâäçéèêëîïôöùûüÿœæÀÂÄÇÉÈÊËÎÏÔÖÙÛÜŸŒÆ";
export const INPUT_CHARS = new RegExp(`^[A-Za-z0-9${ACCENTS} '\\-.,()/&«»":;°%]$`);
export const DESCRIPTION_CHARS = new RegExp(
  `^[A-Za-z0-9${ACCENTS} \n'\\-.,()/&«»*_#\\[\\]\`!:;?%+="€>°]$`,
);

// trim ASCII seulement : un invisible Unicode en bordure (U+FEFF, U+00A0…) est refusé, pas effacé.
const isBlank = (c: string) => c === " " || c === "\t" || c === "\r" || c === "\n";
const trim = (v: string) => {
  let start = 0;
  let end = v.length;
  while (start < end && isBlank(v[start])) start++;
  while (end > start && isBlank(v[end - 1])) end--;
  return v.slice(start, end);
};
// Au-delà de 4 × la longueur max, on ne normalise pas : la taille est refusée sans traitement coûteux.
const bounded = (max: number, normalize: (v: string) => string) => (v: string) => v.length > 4 * max ? v : normalize(v);
// NFC ; apostrophe, guillemets, tirets, points de suspension et espaces insécables ramenés à la graphie ASCII (copier-coller Word).
const nfc = (v: string) =>
  v.normalize("NFC").replaceAll("’", "'").replace(/[\u201c\u201d\u201e\u2033]/g, '"').replaceAll("…", "...")
    .replace(/[\u2013\u2014]/g, "-").replace(/[\u00a0\u202f]/g, " ");
const oneLine = (v: string) => trim(nfc(v)).replace(/ {2,}/g, " ");
// « + de 18 ans » (casse et espaces libres) en début de ligne devient « plus de 18 ans » ; les autres puces « - » / « + » deviennent « * » :
// une cellule CSV ne commence jamais par une formule.
const multiLine = (v: string) =>
  trim(nfc(v).replace(/\r\n?/g, "\n")).replace(/\n{3,}/g, "\n\n")
    .replace(/^\+ +(?=de\b|d')/gim, "plus ").replace(/^[-+] /gm, "* ");

const forbiddenChar = (v: string, allowed: RegExp) => {
  const c = [...v].find((ch) => !allowed.test(ch));
  return c === undefined
    ? true
    : `Caractère non autorisé : U+${c.codePointAt(0)!.toString(16).toUpperCase().padStart(4, "0")}`;
};

// Lien Markdown en ligne ou par référence vers un schéma exécutable.
const DANGEROUS_LINK = /\]\(\s*(?:javascript|data|vbscript):|\]:\s*(?:javascript|data|vbscript):/i;
const DANGEROUS_LINK_MESSAGE = "Les liens javascript:, data: et vbscript: sont interdits";

// Une ligne : libellés. Un « - » ou tout autre premier caractère de formule est refusé (injection CSV).
export const OneLineText = (max: number) =>
  coerce(
    refine(frString(1, max), "input_text", (v) => {
      if (/^[-=+@]/.test(v)) return "Ne peut pas commencer par - = + ou @";
      return forbiddenChar(v, INPUT_CHARS);
    }),
    string(),
    bounded(max, oneLine),
  );
// Plusieurs lignes, Markdown courant, compatible open data (aucun premier caractère de formule).
export const DescriptionText = nullable(coerce(
  refine(frString(1, 2000), "description_text", (v) => {
    if (/^[-+=]/.test(v)) return "Ne peut pas commencer par - + ou = (liste Markdown : « - » suivi d'un espace)";
    if (DANGEROUS_LINK.test(v)) return DANGEROUS_LINK_MESSAGE;
    return forbiddenChar(v, DESCRIPTION_CHARS);
  }),
  string(),
  bounded(2000, (v) => multiLine(v) || null as unknown as string),
));

// URL : ASCII RFC 3986 (IDN en punycode), nom de domaine à point, sans identifiants ni IP.
const RFC3986 = /^https:\/\/[A-Za-z0-9\-._~:/?#[\]@!$&()*+,;=%]+$/;
const Url = nullable(refine(frString(1, 500), "url", (v) => {
  if (!RFC3986.test(v) || /%(?![0-9A-Fa-f]{2})/.test(v) || /%00/.test(v)) {
    return "Lien invalide (ASCII RFC 3986 attendu)";
  }
  let u: URL;
  try {
    u = new URL(v);
  } catch {
    return "Lien invalide";
  }
  if (u.username || u.password || v.split("/")[2].includes("@")) return "Lien sans identifiants attendu";
  return /^([a-z0-9-]+\.)+[a-z][a-z0-9-]*$/i.test(u.hostname) || "Nom de domaine attendu (ni IP ni nom local)";
}));

// Code en majuscules (2a -> 2A) ; le format exact dépend du type, voir crossRuleIssues.
const TerritoryCodePattern = coerce(
  refine(frString(1, 20), "territory_code", (v) => /^[0-9A-Z]+$/.test(v) || "Lettres majuscules et chiffres attendus"),
  string(),
  (v) => /^[0-9A-Za-z]+$/.test(v) ? v.toUpperCase() : v,
);
export const CODE_BY_TYPE: Record<string, RegExp> = {
  com: /^([0-9]{5}|2[AB][0-9]{3})$/,
  epci: /^[0-9]{9}$/,
  aom: /^[0-9]{9}$/,
  dep: /^([0-9]{2}|2[AB]|97[1-6])$/,
  reg: /^[0-9]{2}$/,
  country: /^(XXXXX|99[0-9]{3})$/,
  // territory_id RPC, sans zéro initial (« 036709 » contournerait l'index unique)
  custom: /^[1-9][0-9]{0,8}$/,
};

// Identifiant reçu en query string ou JSON : « abc » ou « 7abc » donnent un 400.
const PositiveId = coerce(frInteger(1, MAX_INT), string(), (v) => /^[0-9]{1,10}$/.test(v) ? Number(v) : v);

const Unique = <T>(v: T[]) => new Set(v).size === v.length || "Doublons interdits";

const fields = {
  territory_type: TerritoryType,
  territory_code: TerritoryCodePattern,
  // Facultatif et ignoré : le libellé vient du référentiel géographique ou du territoire RPC.
  territory_label: optional(any()),
  operator_ids: refine(frArray(frInteger(1, MAX_INT), 1, 50), "unique_operators", Unique),
  premiere_campagne: frBoolean(),
  date_debut: StartDate,
  date_fin: nullable(EndDate),
  budget_incitations: Bounded(LIMITS.budget, 1),
  conducteur_montant_min_par_passager: Bounded(LIMITS.montantParPassager),
  conducteur_montant_max_par_passager: Bounded(LIMITS.montantParPassager),
  conducteur_montant_max_par_mois: Bounded(LIMITS.montantParMois, 1),
  conducteur_trajets_max_par_mois: Bounded(LIMITS.trajetsParMois, 1),
  passager_gratuite: frBoolean(),
  passager_eligible_gratuite: nullable(Eligibilite),
  passager_reduction_ticket: frBoolean(),
  passager_eligibilite_reduction: nullable(Eligibilite),
  passager_montant_ticket: Bounded(LIMITS.montantTicket),
  passager_trajets_max_par_mois: Bounded(LIMITS.trajetsParMois, 1),
  zone_sens_des_trajets: nullable(frEnum(["ET", "OU", "ET/OU"])),
  zone_exclusion: frBoolean(),
  zone_exclusion_liste: DescriptionText,
  autre_exclusion: DescriptionText,
  trajet_distance_min: Bounded(LIMITS.distance),
  trajet_distance_max: Bounded(LIMITS.distance, 1),
  trajet_classe_preuve: refine(frArray(frEnum(["A", "B", "C"]), 1, 3), "unique_classes", Unique),
  lien_page_collectivite: Url,
  autres_informations: DescriptionText,
};

export const CROSS_RULES = {
  dateFinAvantDebut: ["date_fin", "La date de fin doit suivre la date de début"],
  dureeMax: ["date_fin", `La campagne dure ${LIMITS.dureeMaxAnnees} ans au maximum`],
  montantMinSupMax: ["conducteur_montant_min_par_passager", "Le minimum dépasse le maximum"],
  distanceMinSupMax: ["trajet_distance_min", "La distance minimale dépasse la maximale"],
  montantMaxSupPlafond: ["conducteur_montant_max_par_passager", "Le maximum par passager dépasse le plafond mensuel"],
  montantMinSupPlafond: ["conducteur_montant_min_par_passager", "Le minimum par passager dépasse le plafond mensuel"],
  gratuiteSansEligibilite: ["passager_eligible_gratuite", "Précisez qui bénéficie de la gratuité"],
  eligibiliteSansGratuite: ["passager_eligible_gratuite", "Sans gratuité, aucune éligibilité"],
  reductionSansEligibilite: ["passager_eligibilite_reduction", "Précisez qui bénéficie de la réduction"],
  eligibiliteSansReduction: ["passager_eligibilite_reduction", "Sans réduction, aucune éligibilité"],
  ticketSansReduction: ["passager_montant_ticket", "Sans réduction, aucun prix payé par le passager"],
  exclusionSansListe: ["zone_exclusion_liste", "Listez les zones exclues"],
  listeSansExclusion: ["zone_exclusion_liste", "Sans exclusion, aucune zone"],
  codeSelonType: ["territory_code", "Code invalide pour ce type de territoire"],
  franceXXXXX: ["territory_code", "La France entière se déclare avec le code XXXXX, pas 99100"],
  aucuneIncitation: [
    "conducteur_montant_max_par_passager",
    "Renseignez au moins une incitation : montant conducteur, gratuité ou réduction du ticket",
  ],
} as const satisfies Record<string, readonly [string, string]>;

const isNum = (v: unknown): v is number => typeof v === "number" && Number.isFinite(v);
const isDate = (v: unknown): v is string => typeof v === "string" && DATE_RE.test(v) && isCalendarDate(v);

// Règles croisées sur les valeurs brutes (types gardés) : toutes celles en échec sont renvoyées, même si d'autres champs sont invalides.
export function crossRuleIssues(c: Record<string, unknown>): { path: string; message: string }[] {
  const issues: { path: string; message: string }[] = [];
  const fail = (rule: readonly [string, string]) => issues.push({ path: rule[0], message: rule[1] });
  const { date_debut, date_fin } = c;
  if (isDate(date_debut) && isDate(date_fin)) {
    if (date_fin < date_debut) fail(CROSS_RULES.dateFinAvantDebut);
    if (date_fin > `${Number(date_debut.slice(0, 4)) + LIMITS.dureeMaxAnnees}${date_debut.slice(4)}`) {
      fail(CROSS_RULES.dureeMax);
    }
  }
  const minP = c.conducteur_montant_min_par_passager;
  const maxP = c.conducteur_montant_max_par_passager;
  const maxM = c.conducteur_montant_max_par_mois;
  if (isNum(minP) && isNum(maxP) && minP > maxP) fail(CROSS_RULES.montantMinSupMax);
  if (isNum(c.trajet_distance_min) && isNum(c.trajet_distance_max) && c.trajet_distance_min > c.trajet_distance_max) {
    fail(CROSS_RULES.distanceMinSupMax);
  }
  if (isNum(maxP) && isNum(maxM) && maxP > maxM) fail(CROSS_RULES.montantMaxSupPlafond);
  if (isNum(minP) && isNum(maxM) && minP > maxM) fail(CROSS_RULES.montantMinSupPlafond);
  const { passager_gratuite: gratuite, passager_reduction_ticket: reduction } = c;
  if (typeof gratuite === "boolean") {
    if (gratuite && !c.passager_eligible_gratuite) fail(CROSS_RULES.gratuiteSansEligibilite);
    if (!gratuite && c.passager_eligible_gratuite) fail(CROSS_RULES.eligibiliteSansGratuite);
  }
  if (typeof reduction === "boolean") {
    if (reduction && !c.passager_eligibilite_reduction) fail(CROSS_RULES.reductionSansEligibilite);
    if (!reduction && c.passager_eligibilite_reduction) fail(CROSS_RULES.eligibiliteSansReduction);
    if (!reduction && isNum(c.passager_montant_ticket)) fail(CROSS_RULES.ticketSansReduction);
  }
  const zones = typeof c.zone_exclusion_liste === "string" ? bounded(2000, multiLine)(c.zone_exclusion_liste) : "";
  if (typeof c.zone_exclusion === "boolean") {
    if (c.zone_exclusion && !zones) fail(CROSS_RULES.exclusionSansListe);
    if (!c.zone_exclusion && zones) fail(CROSS_RULES.listeSansExclusion);
  }
  const { territory_type: type, territory_code: code } = c;
  if (typeof type === "string" && typeof code === "string" && Object.hasOwn(CODE_BY_TYPE, type)) {
    const upper = /^[0-9A-Za-z]+$/.test(code) ? code.toUpperCase() : code;
    if (!CODE_BY_TYPE[type].test(upper)) fail(CROSS_RULES.codeSelonType);
    else if (type === "country" && upper === "99100") fail(CROSS_RULES.franceXXXXX);
  }
  const noAmount = (v: unknown) => v === null || v === 0;
  if (noAmount(minP) && noAmount(maxP) && gratuite === false && reduction === false) fail(CROSS_RULES.aucuneIncitation);
  return issues;
}

const crossRules = (value: Record<string, unknown>, path: unknown[]) =>
  crossRuleIssues(value).map((i) => ({ path: [...path, i.path], message: i.message }));

// territory_id : territoire simulé par l'équipe RPC, ignoré pour les autres appelants.
export const CreateExternalCampaign = frObject({ ...fields, territory_id: optional(PositiveId) }, crossRules);
export const UpdateExternalCampaign = frObject({ ...fields, uuid: Uuid }, crossRules);
// Identifiant public : l'_id interne n'est jamais exposé.
export const ExternalCampaignId = frObject({ uuid: Uuid });
// Date lue par l'admin : la transition échoue si la campagne a changé depuis (verrou optimiste).
const IsoTimestamp = refine(
  frString(20, 40),
  "iso_timestamp",
  (v) => /^\d{4}-\d{2}-\d{2}T[\d:.]+Z$/.test(v) && !Number.isNaN(Date.parse(v)) || "Horodatage ISO 8601 UTC attendu",
);
export const ValidateExternalCampaign = frObject({ uuid: Uuid, updated_at: IsoTimestamp });
export const PublishExternalCampaign = ValidateExternalCampaign;
export const RejectExternalCampaign = frObject({
  uuid: Uuid,
  updated_at: IsoTimestamp,
  rejection_reason: OneLineText(LIMITS.motifRefus),
});
// Entier reçu en query string.
export const QueryInt = (min: number, max: number) =>
  coerce(frInteger(min, max), string(), (v) => /^[0-9]{1,10}$/.test(v) ? Number(v) : v);
// operator_id / territory_id : simulation de l'équipe RPC, ignorés pour les autres appelants.
export const ExternalCampaigns = frObject({
  uuid: optional(Uuid),
  operator_id: optional(PositiveId),
  territory_id: optional(PositiveId),
  limit: optional(QueryInt(1, LIMITS.liste)),
  offset: optional(QueryInt(0, MAX_INT)),
});

// Recherche de territoires : `type` est une liste séparée par des virgules (ou un paramètre répété).
export const SearchExternalCampaignTerritories = frObject({
  q: coerce(
    refine(
      frString(SEARCH_LIMITS.qMin, SEARCH_LIMITS.qMax),
      "search_text",
      // deno-lint-ignore no-control-regex
      (v) => !/[\u0000-\u001f\u007f]/.test(v) || "Caractère de contrôle interdit",
    ),
    string(),
    bounded(SEARCH_LIMITS.qMax, (v) => trim(v.normalize("NFC"))),
  ),
  type: optional(coerce(frArray(TerritoryType, 1, TERRITORY_TYPES.length), string(), (v) => v.split(","))),
  limit: optional(QueryInt(1, SEARCH_LIMITS.limitMax)),
  offset: optional(QueryInt(0, SEARCH_LIMITS.offsetMax)),
});

export type CreateExternalCampaign = Infer<typeof CreateExternalCampaign>;
export type UpdateExternalCampaign = Infer<typeof UpdateExternalCampaign>;
export type ValidateExternalCampaign = Infer<typeof ValidateExternalCampaign>;
export type PublishExternalCampaign = ValidateExternalCampaign;
export type RejectExternalCampaign = Infer<typeof RejectExternalCampaign>;
export type ExternalCampaignId = Infer<typeof ExternalCampaignId>;
export type SearchExternalCampaignTerritories = Infer<typeof SearchExternalCampaignTerritories>;
export type ExternalCampaigns = Infer<typeof ExternalCampaigns>;
