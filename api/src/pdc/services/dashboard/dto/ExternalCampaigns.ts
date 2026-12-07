import {
  array,
  assign,
  boolean,
  coerce,
  enums,
  Infer,
  integer,
  nullable,
  object,
  optional,
  pattern,
  refine,
  size,
  string,
} from "@/lib/superstruct/index.ts";
import { Serial, Uuid } from "@/pdc/providers/superstruct/shared/index.ts";

const TerritoryType = enums(["com", "epci", "aom", "dep", "reg", "country", "custom"]);
const Eligibilite = enums(["tous", "jeunes_18_25", "demandeurs_emploi", "mineurs", "autre"]);

// Années plausibles pour une campagne : 2010 à l'année courante + 2 (calculée à chaque validation).
const MIN_YEAR = 2010;
const MAX_START_OFFSET = 2;
// Chaîne AAAA-MM-JJ (comparable telle quelle) ; `DateOnly` partagé convertit en Date.
// Aller-retour : refuse les dates impossibles (2026-02-31) et l'année 0000 que Postgres rejetterait en 500.
// La borne de date_fin ajoute la durée maximale : la règle croisée tranche ensuite.
const IsoDate = (maxOffset: number) =>
  refine(pattern(string(), /^\d{4}-\d{2}-\d{2}$/), "iso_date", (v) => {
    const d = new Date(`${v}T00:00:00Z`);
    if (Number.isNaN(d.getTime()) || d.toISOString().slice(0, 10) !== v) return "Date invalide";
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
} as const;
const StartDate = IsoDate(MAX_START_OFFSET);
const EndDate = IsoDate(MAX_START_OFFSET + LIMITS.dureeMaxAnnees);
const Bounded = (max: number) => nullable(size(integer(), 0, max));

// Texte libre en liste blanche (open data) : refus explicite, jamais de suppression silencieuse.
// L'apostrophe typographique est normalisée en ' (une seule graphie en base et dans les CSV).
const ACCENTS = "àâäçéèêëîïôöùûüÿœæÀÂÄÇÉÈÊËÎÏÔÖÙÛÜŸŒÆ";
const INPUT_CHARS = new RegExp(`^[A-Za-z0-9${ACCENTS} '\\-.,()/&«»]$`);
const DESCRIPTION_CHARS = new RegExp(`^[A-Za-z0-9${ACCENTS} \n'\\-.,()/&«»*_#\\[\\]\`!:;?%+="€>]$`);

// trim ASCII seulement : un invisible Unicode en bordure (U+FEFF, U+00A0…) est refusé, pas effacé.
const isBlank = (c: string) => c === " " || c === "\t" || c === "\r" || c === "\n";
const trim = (v: string) => {
  let start = 0;
  let end = v.length;
  while (start < end && isBlank(v[start])) start++;
  while (end > start && isBlank(v[end - 1])) end--;
  return v.slice(start, end);
};
// Au-delà de 4 × la longueur max, on ne normalise pas : `size` refuse sans traitement coûteux.
const bounded = (max: number, normalize: (v: string) => string) => (v: string) => v.length > 4 * max ? v : normalize(v);
// NFC ; apostrophe et tirets typographiques, espaces insécables ramenés à la graphie ASCII (copier-coller Word).
const nfc = (v: string) =>
  v.normalize("NFC").replaceAll("’", "'").replace(/[\u2013\u2014]/g, "-").replace(/[\u00a0\u202f]/g, " ");
const oneLine = (v: string) => trim(nfc(v)).replace(/ {2,}/g, " ");
// « + de 18 ans » en début de ligne devient « plus de 18 ans » ; les autres puces « - » / « + » deviennent « * » :
// une cellule CSV ne commence jamais par une formule.
const multiLine = (v: string) =>
  trim(nfc(v).replace(/\r\n?/g, "\n")).replace(/\n{3,}/g, "\n\n")
    .replace(/^\+ (?=de\b|d')/gm, "plus ").replace(/^[-+] /gm, "* ");

const forbiddenChar = (v: string, allowed: RegExp) => {
  const c = [...v].find((ch) => !allowed.test(ch));
  return c === undefined
    ? true
    : `Caractère non autorisé : U+${c.codePointAt(0)!.toString(16).toUpperCase().padStart(4, "0")}`;
};

// Une ligne : libellés. Un « - » ou tout autre premier caractère de formule est refusé (injection CSV).
const InputText = coerce(
  refine(size(string(), 1, 256), "input_text", (v) => {
    if (/^[-=+@]/.test(v)) return "Ne peut pas commencer par - = + ou @";
    return forbiddenChar(v, INPUT_CHARS);
  }),
  string(),
  bounded(256, oneLine),
);
// Plusieurs lignes, Markdown courant, compatible open data (aucun premier caractère de formule).
const DescriptionText = nullable(coerce(
  refine(size(string(), 1, 2000), "description_text", (v) => {
    if (/^[-+=]/.test(v)) return "Ne peut pas commencer par - + ou = (liste Markdown : « - » suivi d'un espace)";
    return forbiddenChar(v, DESCRIPTION_CHARS);
  }),
  string(),
  bounded(2000, (v) => multiLine(v) || null as unknown as string),
));

// URL : ASCII RFC 3986 (IDN en punycode), nom de domaine à point, sans identifiants ni IP.
const RFC3986 = /^https:\/\/[A-Za-z0-9\-._~:/?#[\]@!$&()*+,;=%]+$/;
const Url = nullable(refine(size(string(), 1, 500), "url", (v) => {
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

// Code en majuscules (2a -> 2A) ; le format exact dépend du type, voir crossRuleError.
const TerritoryCodePattern = coerce(
  pattern(string(), /^[0-9A-Z]{1,20}$/),
  string(),
  (v) => /^[0-9A-Za-z]+$/.test(v) ? v.toUpperCase() : v,
);
const CODE_BY_TYPE: Record<string, RegExp> = {
  com: /^([0-9]{5}|2[AB][0-9]{3})$/,
  epci: /^[0-9]{9}$/,
  aom: /^[0-9]{9}$/,
  dep: /^([0-9]{2}|2[AB]|97[1-6])$/,
  reg: /^[0-9]{2}$/,
  country: /^(XXXXX|99[0-9]{3})$/,
  // territory_id RPC, sans zéro initial (« 036709 » contournerait l'index unique)
  custom: /^[1-9][0-9]{0,8}$/,
};

// Identifiant reçu en query string ou JSON : « abc » ou « 7abc » donnent un 400 (l'`Id` partagé lève et fait un 500).
const PositiveId = coerce(size(integer(), 1, 2147483647), string(), (v) => /^[0-9]{1,10}$/.test(v) ? Number(v) : v);

const Unique = <T>(v: T[]) => new Set(v).size === v.length || "Doublons interdits";

const fields = {
  territory_type: TerritoryType,
  territory_code: TerritoryCodePattern,
  territory_label: InputText,
  operator_ids: refine(size(array(size(Serial, 1, 2147483647)), 1, 50), "unique_operators", Unique),
  premiere_campagne: boolean(),
  date_debut: StartDate,
  date_fin: nullable(EndDate),
  budget_incitations: Bounded(LIMITS.budget),
  conducteur_montant_min_par_passager: Bounded(LIMITS.montantParPassager),
  conducteur_montant_max_par_passager: Bounded(LIMITS.montantParPassager),
  conducteur_montant_max_par_mois: Bounded(LIMITS.montantParMois),
  conducteur_trajets_max_par_mois: Bounded(LIMITS.trajetsParMois),
  passager_gratuite: boolean(),
  passager_eligible_gratuite: nullable(Eligibilite),
  passager_reduction_ticket: boolean(),
  passager_eligibilite_reduction: nullable(Eligibilite),
  passager_montant_ticket: Bounded(LIMITS.montantTicket),
  passager_trajets_max_par_mois: Bounded(LIMITS.trajetsParMois),
  zone_sens_des_trajets: nullable(enums(["ET", "OU", "ET/OU"])),
  zone_exclusion: boolean(),
  zone_exclusion_liste: DescriptionText,
  autre_exclusion: DescriptionText,
  trajet_distance_min: Bounded(LIMITS.distance),
  trajet_distance_max: Bounded(LIMITS.distance),
  trajet_classe_preuve: refine(size(array(enums(["A", "B", "C"])), 1, 3), "unique_classes", Unique),
  lien_page_collectivite: Url,
  autres_informations: DescriptionText,
};

type Fields = Infer<ReturnType<typeof object<typeof fields>>>;

// Mêmes règles croisées que le formulaire app-partners (helpers/externalCampaign.ts).
export function crossRuleError(c: Fields): string | true {
  if (c.date_fin && c.date_fin < c.date_debut) return "date_fin doit suivre date_debut";
  if (
    c.date_fin && c.date_fin > `${Number(c.date_debut.slice(0, 4)) + LIMITS.dureeMaxAnnees}${c.date_debut.slice(4)}`
  ) {
    return `durée supérieure à ${LIMITS.dureeMaxAnnees} ans`;
  }
  const minP = c.conducteur_montant_min_par_passager;
  const maxP = c.conducteur_montant_max_par_passager;
  if (minP !== null && maxP !== null && minP > maxP) return "montant min par passager supérieur au max";
  if (
    c.trajet_distance_min !== null && c.trajet_distance_max !== null && c.trajet_distance_min > c.trajet_distance_max
  ) {
    return "distance min supérieure à la max";
  }
  const maxM = c.conducteur_montant_max_par_mois;
  if (maxP !== null && maxM !== null && maxP > maxM) return "montant max par passager supérieur au plafond mensuel";
  if (minP !== null && maxM !== null && minP > maxM) return "montant min par passager supérieur au plafond mensuel";
  if (c.passager_gratuite && !c.passager_eligible_gratuite) return "éligibilité à la gratuité requise";
  if (!c.passager_gratuite && c.passager_eligible_gratuite) return "éligibilité à la gratuité sans gratuité";
  if (c.passager_reduction_ticket && !c.passager_eligibilite_reduction) return "éligibilité à la réduction requise";
  if (!c.passager_reduction_ticket && c.passager_eligibilite_reduction) {
    return "éligibilité à la réduction sans réduction";
  }
  if (c.passager_montant_ticket !== null && !c.passager_reduction_ticket) return "montant du ticket sans réduction";
  if (c.zone_exclusion && !c.zone_exclusion_liste) return "liste des zones exclues requise";
  if (!c.zone_exclusion && c.zone_exclusion_liste) return "liste des zones exclues sans exclusion";
  if (!Object.hasOwn(CODE_BY_TYPE, c.territory_type) || !CODE_BY_TYPE[c.territory_type].test(c.territory_code)) {
    return `code territoire invalide pour le type ${c.territory_type}`;
  }
  return true;
}

// territory_id : territoire simulé par l'équipe RPC, ignoré pour les autres appelants.
export const CreateExternalCampaign = refine(
  assign(object(fields), object({ territory_id: optional(PositiveId) })),
  "external_campaign",
  crossRuleError,
);
export const UpdateExternalCampaign = refine(
  assign(object(fields), object({ uuid: Uuid })),
  "external_campaign",
  crossRuleError,
);
// Identifiant public : l'_id interne n'est jamais exposé.
export const ExternalCampaignId = object({ uuid: Uuid });
// Date lue par l'admin : la validation échoue si la campagne a changé depuis (verrou optimiste).
const IsoTimestamp = refine(
  size(string(), 20, 40),
  "iso_timestamp",
  (v) => /^\d{4}-\d{2}-\d{2}T[\d:.]+Z$/.test(v) && !Number.isNaN(Date.parse(v)) || "Horodatage ISO 8601 UTC attendu",
);
export const ValidateExternalCampaign = object({ uuid: Uuid, updated_at: IsoTimestamp });
// Entier reçu en query string.
const QueryInt = (min: number, max: number) =>
  coerce(size(integer(), min, max), string(), (v) => /^[0-9]{1,10}$/.test(v) ? Number(v) : v);
// operator_id / territory_id : simulation de l'équipe RPC, ignorés pour les autres appelants.
export const ExternalCampaigns = object({
  uuid: optional(Uuid),
  operator_id: optional(PositiveId),
  territory_id: optional(PositiveId),
  limit: optional(QueryInt(1, LIMITS.liste)),
  offset: optional(QueryInt(0, 2147483647)),
});

export type CreateExternalCampaign = Infer<typeof CreateExternalCampaign>;
export type UpdateExternalCampaign = Infer<typeof UpdateExternalCampaign>;
export type ValidateExternalCampaign = Infer<typeof ValidateExternalCampaign>;
export type ExternalCampaignId = Infer<typeof ExternalCampaignId>;
export type ExternalCampaigns = Infer<typeof ExternalCampaigns>;
