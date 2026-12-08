import { type PerimeterType, perimeterTypes } from "@/interfaces/searchInterface";
import { z } from "zod";

export const eligibilites = ["tous", "jeunes_18_25", "demandeurs_emploi", "mineurs", "autre"] as const;
export const eligibiliteLabels: Record<(typeof eligibilites)[number], string> = {
  tous: "Tous",
  jeunes_18_25: "Jeunes 18-25 ans",
  demandeurs_emploi: "Demandeurs d'emploi",
  mineurs: "Mineurs",
  autre: "Autre",
};
export const sensTrajets = ["ET", "OU", "ET/OU"] as const;
export const sensTrajetsLabels: Record<(typeof sensTrajets)[number], string> = {
  ET: "Origine ET destination dans la zone",
  OU: "Origine OU destination dans la zone",
  "ET/OU": "Les deux sont acceptés",
};
export const classesPreuve = ["A", "B", "C"] as const;
export const campaignStatuses = ["draft", "validated", "published", "rejected"] as const;
export const campaignStatusLabels: Record<(typeof campaignStatuses)[number], string> = {
  draft: "Brouillon",
  validated: "Validée",
  published: "Publiée",
  rejected: "Refusée",
};

// Bornes métier, mêmes valeurs que l'API (dto/ExternalCampaigns.ts) ; montants en euros ici, en centimes côté API.
export const LIMITS = {
  distance: 300,
  montantParPassager: 20,
  montantParMois: 1000,
  trajetsParMois: 200,
  montantTicket: 50,
  budget: 50_000_000,
  dureeMaxAnnees: 5,
  liste: 200,
  motifRefus: 500,
} as const;
// `strict` : un « max » renseigné vaut au moins 1 (1 centime pour un montant) ; 0 n'a pas de sens métier.
const montant = (max: number, strict = false) =>
  z
    .number()
    .min(strict ? 0.01 : 0, { message: strict ? "Le montant doit être supérieur à 0" : "Le montant doit être positif" })
    .max(max, { message: `${max} € au maximum` })
    .nullable();
const entier = (max: number, strict = false) =>
  z.number().int({ message: "Nombre entier attendu" }).min(strict ? 1 : 0, { message: strict ? "Doit valoir au moins 1" : "Doit être positif" }).max(max, { message: `${max} au maximum` }).nullable();
// Mêmes listes blanches et mêmes normalisations que l'API (dto/ExternalCampaigns.ts) : refus explicite, jamais d'effacement.
const ACCENTS = "àâäçéèêëîïôöùûüÿœæÀÂÄÇÉÈÊËÎÏÔÖÙÛÜŸŒÆ";
const INPUT_RE = new RegExp(`^[A-Za-z0-9${ACCENTS} '\\-.,()/&«»":;°%]*$`);
const DESCRIPTION_RE = new RegExp(`^[A-Za-z0-9${ACCENTS} \\n'\\-.,()/&«»*_#\\[\\]\`!:;?%+="€>°]*$`);
const isBlank = (c: string) => c === " " || c === "\t" || c === "\r" || c === "\n";
const trim = (v: string) => {
  let start = 0;
  let end = v.length;
  while (start < end && isBlank(v[start])) start++;
  while (end > start && isBlank(v[end - 1])) end--;
  return v.slice(start, end);
};
// Au-delà de 4 × la longueur max, on ne normalise pas : la validation de longueur refuse sans traitement coûteux.
const bounded = (max: number, normalize: (v: string) => string) => (v: string) =>
  v.length > 4 * max ? v : normalize(v);
const nfc = (v: string) =>
  v
    .normalize("NFC")
    .replaceAll("’", "'")
    .replace(/[\u201c\u201d\u201e\u2033]/g, '"')
    .replaceAll("…", "...")
    .replace(/[\u2013\u2014]/g, "-")
    .replace(/[\u00a0\u202f]/g, " ");
export const normalizeLine = (v: string) => trim(nfc(v)).replace(/ {2,}/g, " ");
export const normalizeMultiline = (v: string) =>
  trim(nfc(v).replace(/\r\n?/g, "\n")).replace(/\n{3,}/g, "\n\n").replace(/^\+ +(?=de\b|d')/gim, "plus ").replace(/^[-+] /gm, "* ");
// Lien Markdown en ligne ou par référence vers un schéma exécutable.
const DANGEROUS_LINK = /\]\(\s*(?:javascript|data|vbscript):|\]:\s*(?:javascript|data|vbscript):/i;
const charsMessage = "Caractères non autorisés : lettres, chiffres et ponctuation courante seulement";

const texte = (max: number, multiline = true) =>
  z
    .string()
    .transform(bounded(max, multiline ? normalizeMultiline : normalizeLine))
    .pipe(
      z
        .string()
        .max(max, { message: `${max} caractères maximum` })
        .regex(multiline ? DESCRIPTION_RE : INPUT_RE, { message: charsMessage })
        .refine((v) => (multiline ? !/^[-+=]/.test(v) : !/^[-=+@]/.test(v)), {
          message: multiline ? "Ne peut pas commencer par - + ou =" : "Ne peut pas commencer par - = + ou @",
        })
        .refine((v) => !multiline || !DANGEROUS_LINK.test(v), {
          message: "Les liens javascript:, data: et vbscript: sont interdits",
        })
        .transform((v) => v || null),
    );

// Années plausibles : 2010 à l'année courante + 2 ; date_fin y ajoute la durée maximale (la règle croisée tranche).
const MIN_YEAR = 2010;
const maxYear = (offset: number) => new Date().getUTCFullYear() + offset;
const yearInRange = (offset: number) => (v: string) => {
  const year = Number(v.slice(0, 4));
  return year >= MIN_YEAR && year <= maxYear(offset);
};
const yearMessage = (offset: number) => () => `Année comprise entre ${MIN_YEAR} et ${maxYear(offset)}`;
const START_OFFSET = 2;
const END_OFFSET = START_OFFSET + LIMITS.dureeMaxAnnees;

// ASCII RFC 3986, nom de domaine à point, sans identifiants ni IP.
const RFC3986 = /^https:\/\/[A-Za-z0-9\-._~:/?#[\]@!$&()*+,;=%]+$/;
const urlOk = (v: string) => {
  if (!RFC3986.test(v) || /%(?![0-9A-Fa-f]{2})|%00/.test(v)) return false;
  try {
    const u = new URL(v);
    return !u.username && !u.password && !v.split("/")[2].includes("@") &&
      /^([a-z0-9-]+\.)+[a-z][a-z0-9-]*$/i.test(u.hostname);
  } catch {
    return false;
  }
};

type CrossRuleDraft = Partial<Record<string, unknown>>;

const isNum = (v: unknown): v is number => typeof v === "number" && !Number.isNaN(v);
const isCalendarDate = (v: string) => {
  const d = new Date(`${v}T00:00:00Z`);
  return !Number.isNaN(d.getTime()) && d.toISOString().slice(0, 10) === v;
};

// Règles croisées tolérantes aux brouillons incomplets, évaluables même si le reste du schéma échoue.
export const crossRuleIssues = (row: CrossRuleDraft): { path: string; message: string }[] => {
  const issues: { path: string; message: string }[] = [];
  const issue = (path: string, message: string) => issues.push({ path, message });
  const date_debut = typeof row.date_debut === "string" && isCalendarDate(row.date_debut) ? row.date_debut : undefined;
  const date_fin = typeof row.date_fin === "string" && isCalendarDate(row.date_fin) ? row.date_fin : undefined;
  if (date_fin && date_debut && date_fin < date_debut) {
    issue("date_fin", "La date de fin doit suivre la date de début");
  }
  const min = row.conducteur_montant_min_par_passager;
  const max = row.conducteur_montant_max_par_passager;
  if (isNum(min) && isNum(max) && min > max) {
    issue("conducteur_montant_min_par_passager", "Le minimum dépasse le maximum");
  }
  if (
    isNum(row.trajet_distance_min) &&
    isNum(row.trajet_distance_max) &&
    row.trajet_distance_min > row.trajet_distance_max
  ) {
    issue("trajet_distance_min", "La distance minimale dépasse la maximale");
  }
  const maxMois = row.conducteur_montant_max_par_mois;
  if (isNum(max) && isNum(maxMois) && max > maxMois) {
    issue("conducteur_montant_max_par_passager", "Le maximum par passager dépasse le plafond mensuel");
  } else if (isNum(min) && isNum(maxMois) && min > maxMois) {
    issue("conducteur_montant_min_par_passager", "Le minimum par passager dépasse le plafond mensuel");
  }
  if (
    date_fin && date_debut &&
    date_fin > `${Number(date_debut.slice(0, 4)) + LIMITS.dureeMaxAnnees}${date_debut.slice(4)}`
  ) {
    issue("date_fin", `La campagne dure ${LIMITS.dureeMaxAnnees} ans au maximum`);
  }
  if (isNum(row.passager_montant_ticket) && !row.passager_reduction_ticket) {
    issue("passager_montant_ticket", "Sans réduction, aucun prix payé par le passager");
  }
  if (row.passager_gratuite && !row.passager_eligible_gratuite) {
    issue("passager_eligible_gratuite", "Précisez qui bénéficie de la gratuité");
  }
  if (!row.passager_gratuite && row.passager_eligible_gratuite) {
    issue("passager_eligible_gratuite", "Sans gratuité, aucune éligibilité");
  }
  if (row.passager_reduction_ticket && !row.passager_eligibilite_reduction) {
    issue("passager_eligibilite_reduction", "Précisez qui bénéficie de la réduction");
  }
  if (!row.passager_reduction_ticket && row.passager_eligibilite_reduction) {
    issue("passager_eligibilite_reduction", "Sans réduction, aucune éligibilité");
  }
  const zones = typeof row.zone_exclusion_liste === "string" ? normalizeMultiline(row.zone_exclusion_liste) : "";
  if (
    (min === null || min === 0) && (max === null || max === 0) &&
    row.passager_gratuite === false && row.passager_reduction_ticket === false
  ) {
    issue(
      "conducteur_montant_max_par_passager",
      "Renseignez au moins une incitation : montant conducteur, gratuité ou réduction du ticket",
    );
  }
  if (row.zone_exclusion && !zones) issue("zone_exclusion_liste", "Listez les zones exclues");
  if (!row.zone_exclusion && zones) issue("zone_exclusion_liste", "Sans exclusion, aucune zone");
  return issues;
};

// Montants en euros côté formulaire ; l'API les stockera en centimes.
export const externalCampaignSchema = z
  .object({
    // Le libellé n'est qu'affiché : le serveur le déduit du référentiel.
    territory: z.object(
      { type: z.enum(perimeterTypes), code: z.string().min(1), label: z.string() },
      { message: "Sélectionnez un territoire" },
    ),
    operator_ids: z.array(z.number().int().min(1)).refine((ids) => new Set(ids).size === ids.length, { message: "Opérateurs en double" }).min(1, { message: "Sélectionnez au moins un opérateur" }),
    premiere_campagne: z.boolean(),
    date_debut: z.string().date("Date de début requise").refine(yearInRange(START_OFFSET), { error: yearMessage(START_OFFSET) }),
    date_fin: z.string().date("Date invalide").refine(yearInRange(END_OFFSET), { error: yearMessage(END_OFFSET) }).nullable(),
    budget_incitations: montant(LIMITS.budget, true),
    conducteur_montant_min_par_passager: montant(LIMITS.montantParPassager),
    conducteur_montant_max_par_passager: montant(LIMITS.montantParPassager),
    conducteur_montant_max_par_mois: montant(LIMITS.montantParMois, true),
    conducteur_trajets_max_par_mois: entier(LIMITS.trajetsParMois, true),
    passager_gratuite: z.boolean(),
    passager_eligible_gratuite: z.enum(eligibilites).nullable(),
    passager_reduction_ticket: z.boolean(),
    passager_eligibilite_reduction: z.enum(eligibilites).nullable(),
    passager_montant_ticket: montant(LIMITS.montantTicket),
    passager_trajets_max_par_mois: entier(LIMITS.trajetsParMois, true),
    zone_sens_des_trajets: z.enum(sensTrajets).nullable(),
    zone_exclusion: z.boolean(),
    zone_exclusion_liste: texte(2000).nullable(),
    autre_exclusion: texte(2000).nullable(),
    trajet_distance_min: entier(LIMITS.distance),
    trajet_distance_max: entier(LIMITS.distance, true),
    trajet_classe_preuve: z.array(z.enum(classesPreuve)).min(1, { message: "Cochez au moins une classe de preuve" }),
    lien_page_collectivite: z
      .string()
      .trim()
      .url({ message: "Lien invalide" })
      .regex(/^https:\/\//, { message: "Le lien doit commencer par https://" })
      .refine(urlOk, { message: "Lien invalide : adresse ASCII avec nom de domaine, sans identifiants" })
      .nullable(),
    autres_informations: texte(2000).nullable(),
  })
  .superRefine((row, ctx) => {
    for (const { path, message } of crossRuleIssues(row)) {
      ctx.addIssue({ code: "custom", path: [path], message });
    }
  });

// Champs dont le « touché » révèle aussi l'erreur d'une règle croisée portée par la clé.
export const linkedFields: Record<string, string[]> = {
  date_fin: ["date_debut"],
  conducteur_montant_min_par_passager: ["conducteur_montant_max_par_passager"],
  conducteur_montant_max_par_passager: ["conducteur_montant_min_par_passager", "passager_gratuite", "passager_reduction_ticket"],
  trajet_distance_min: ["trajet_distance_max"],
  passager_eligible_gratuite: ["passager_gratuite"],
  passager_eligibilite_reduction: ["passager_reduction_ticket"],
  zone_exclusion_liste: ["zone_exclusion"],
};

export type FieldErrors = Record<string, string[] | undefined>;

// Première erreur de chaque champ touché (ou de tous au submit).
export const visibleErrors = (
  errors: FieldErrors,
  touched: ReadonlySet<string>,
  submitted: boolean,
): Record<string, string> => {
  const out: Record<string, string> = {};
  for (const [key, messages] of Object.entries(errors)) {
    const message = messages?.[0];
    if (!message) continue;
    if (submitted || touched.has(key) || (linkedFields[key] ?? []).some((k) => touched.has(k))) out[key] = message;
  }
  return out;
};

export type ExternalCampaignForm = z.input<typeof externalCampaignSchema>;

export type CampaignStatus = (typeof campaignStatuses)[number];

export interface ExternalCampaign extends ExternalCampaignForm {
  uuid: string;
  status: CampaignStatus;
  // Motif du refus : renseigné seulement quand `status` vaut `rejected`.
  rejection_reason: string | null;
  updated_at: string;
  created_by_operator_id: number | null;
  created_by_territory_id: number | null;
}

// Motif de refus d'une campagne : une ligne, mêmes règles et mêmes normalisations que les libellés de l'API.
export const rejectionReasonSchema = texte(LIMITS.motifRefus, false).refine((v) => v !== null, { message: "Motif requis" });

export const emptyExternalCampaign = (): Omit<ExternalCampaignForm, "territory"> & {
  territory: ExternalCampaignForm["territory"] | null;
} => ({
  territory: null,
  operator_ids: [],
  premiere_campagne: false,
  date_debut: "",
  date_fin: null,
  budget_incitations: null,
  conducteur_montant_min_par_passager: null,
  conducteur_montant_max_par_passager: null,
  conducteur_montant_max_par_mois: null,
  conducteur_trajets_max_par_mois: null,
  passager_gratuite: false,
  passager_eligible_gratuite: null,
  passager_reduction_ticket: false,
  passager_eligibilite_reduction: null,
  passager_montant_ticket: null,
  passager_trajets_max_par_mois: null,
  zone_sens_des_trajets: null,
  zone_exclusion: false,
  zone_exclusion_liste: null,
  autre_exclusion: null,
  trajet_distance_min: null,
  trajet_distance_max: null,
  trajet_classe_preuve: [],
  lien_page_collectivite: null,
  autres_informations: null,
});

// Mêmes règles que l'API (externalCampaignAccess.ts) : seuls les admins écrivent ;
// un opérateur modifie ses campagnes mono-opérateur, les multi-opérateurs sont saisies par l'équipe RPC.
export const canCreateCampaign = (role: string) =>
  role === "registry.admin" || role === "operator.admin" || role === "territory.admin";

export const canEditCampaign = (
  campaign: Pick<ExternalCampaign, "operator_ids" | "created_by_operator_id" | "created_by_territory_id" | "status">,
  user: { role: string; operator_id: number | null; territory_id?: number | null },
) => {
  if (user.role === "registry.admin") return true;
  // Une campagne publiée n'est plus modifiable ni supprimable que par l'équipe RPC.
  if (campaign.status === "published") return false;
  // L'API ne liste à un territoire que les campagnes qu'il a saisies ou qui portent sur lui : il a la main dessus.
  if (user.role === "territory.admin") return user.territory_id != null;
  return (
    user.role === "operator.admin" &&
    user.operator_id !== null &&
    campaign.created_by_operator_id === user.operator_id &&
    campaign.operator_ids.length === 1 &&
    campaign.operator_ids[0] === user.operator_id
  );
};

// La simulation n'existe que côté front (session = registry) : la liste est filtrée par paramètre,
// les actions restent celles de l'équipe RPC.
export const campaignListScope = (
  user: { operator_id: number | null; territory_id: number | null },
  simulatedRole: "operator" | "territory" | undefined,
): { params: { operator_id?: number; territory_id?: number }; pending: boolean } => {
  if (!simulatedRole) return { params: {}, pending: false };
  const id = simulatedRole === "operator" ? user.operator_id : user.territory_id;
  if (!id) return { params: {}, pending: true };
  return { params: simulatedRole === "operator" ? { operator_id: id } : { territory_id: id }, pending: false };
};

// L'API stocke les montants en centimes et le territoire à plat.
const MONTANTS = [
  "budget_incitations",
  "conducteur_montant_min_par_passager",
  "conducteur_montant_max_par_passager",
  "conducteur_montant_max_par_mois",
  "passager_montant_ticket",
] as const;

interface ApiTerritory {
  territory_type: PerimeterType;
  territory_code: string;
}
// Le libellé n'est pas envoyé : le serveur le déduit du référentiel et le renvoie en lecture.
export type ExternalCampaignPayload = Omit<ExternalCampaignForm, "territory"> & ApiTerritory;
export type ExternalCampaignApiRow = ExternalCampaignPayload & { territory_label: string } & Omit<ExternalCampaign, keyof ExternalCampaignForm>;

// Champs posés par le serveur : le schéma d'entrée de l'API les refuse (`never`) si une ligne éditée les renvoie.
const SERVER_FIELDS = [
  "created_by_operator_id",
  "created_by_territory_id",
  "created_by_user_id",
  "updated_by_user_id",
  "updated_by_operator_id",
  "updated_by_territory_id",
  "status",
  "rejection_reason",
  "validated_at",
  "validated_by",
  "rejected_at",
  "rejected_by",
  "published_at",
  "published_by",
  "created_at",
  "updated_at",
  "deleted_at",
  "territory_label",
];

// Un champ dépendant d'une case décochée repasse à null : l'API refuse une valeur orpheline.
export const withoutStale = <T extends CrossRuleDraft>(row: T): T => ({
  ...row,
  ...(row.passager_gratuite ? {} : { passager_eligible_gratuite: null }),
  ...(row.passager_reduction_ticket ? {} : { passager_eligibilite_reduction: null, passager_montant_ticket: null }),
  ...(row.zone_exclusion ? {} : { zone_exclusion_liste: null }),
});

const emptyToNull = (v: string | null | undefined) => (v === "" ? null : (v ?? null));
const SHORT_TEXTS = ["lien_page_collectivite"] as const;
const LONG_TEXTS = ["zone_exclusion_liste", "autre_exclusion", "autres_informations"] as const;

export const toApiPayload = ({ territory, ...row }: ExternalCampaignForm): ExternalCampaignPayload => {
  const rest = Object.fromEntries(Object.entries(row).filter(([k]) => !SERVER_FIELDS.includes(k))) as typeof row;
  const payload: ExternalCampaignPayload = {
    ...withoutStale(rest),
    territory_type: territory.type,
    territory_code: territory.code.trim().toUpperCase(),
  };
  for (const k of MONTANTS) {
    const v = payload[k];
    payload[k] = v === null || v === undefined ? null : Math.round(v * 100);
  }
  for (const k of SHORT_TEXTS) payload[k] = emptyToNull(payload[k]?.trim());
  for (const k of LONG_TEXTS) payload[k] = emptyToNull(payload[k] && normalizeMultiline(payload[k]));
  return payload;
};

export const fromApiRow = ({
  territory_type,
  territory_code,
  territory_label,
  ...rest
}: ExternalCampaignApiRow): ExternalCampaign => {
  const row: ExternalCampaign = {
    ...rest,
    territory: { type: territory_type, code: territory_code, label: territory_label },
  };
  for (const k of MONTANTS) {
    const v = row[k];
    row[k] = v === null || v === undefined ? null : v / 100;
  }
  return row;
};
