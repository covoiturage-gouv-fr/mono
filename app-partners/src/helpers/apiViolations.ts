export interface Violation {
  path: string[];
  message: string;
}

// L'API sérialise chaque violation superstruct en « chemin : message » (ValidatorMiddleware) ; le chemin est vide pour une violation de l'objet entier.
const VIOLATION = /^([^:]*) : ([\s\S]+)$/;

export const parseViolations = (body: unknown): Violation[] | undefined => {
  if (!Array.isArray(body) || body.length === 0) return undefined;
  const parsed = body.map((line) => (typeof line === "string" ? VIOLATION.exec(line) : null));
  if (parsed.some((m) => m === null)) return undefined;
  return parsed.map((m) => ({ path: m![1] ? m![1].split(",") : [], message: m![2] }));
};

const MAX_INT_BOUND = 2147483647;

// size() superstruct sur chaîne ou tableau (Varchar = 0..256) ; les bornes sont entre accents graves selon la version.
const SIZE =
  /^Expected an? (string|array) with a length between `?(\d+)`? and `?(\d+)`? but received one with a length of `?(\d+)`?$/;

// Messages français constants de l'API, relayés tels quels : api/src/pdc/providers/superstruct/shared/index.ts,
// api/src/pdc/services/dashboard/dto/{frenchStructs,ExternalCampaigns}.ts et helpers/externalCampaignReferences.ts.
const KNOWN_VIOLATIONS = new Set([
  "Les balises et les caractères de contrôle ne sont pas autorisés",
  "Le texte ne peut pas commencer par =, +, - ou @",
  "Valeur requise",
  "Texte attendu",
  "Nombre entier attendu",
  "Booléen attendu (true ou false)",
  "Liste attendue",
  "Objet attendu",
  "Champ inconnu",
  "Identifiant invalide (UUID attendu)",
  "Date attendue au format AAAA-MM-JJ",
  "Date invalide",
  "Horodatage ISO 8601 UTC attendu",
  "Caractère de contrôle interdit",
  "Les liens javascript:, data: et vbscript: sont interdits",
  "Ne peut pas commencer par - = + ou @",
  "Ne peut pas commencer par - + ou = (liste Markdown : « - » suivi d'un espace)",
  "Lien invalide (ASCII RFC 3986 attendu)",
  "Lien invalide",
  "Lien sans identifiants attendu",
  "Nom de domaine attendu (ni IP ni nom local)",
  "Lettres majuscules et chiffres attendus",
  "Doublons interdits",
  "La date de fin doit suivre la date de début",
  "Le minimum dépasse le maximum",
  "La distance minimale dépasse la maximale",
  "Le maximum par passager dépasse le plafond mensuel",
  "Le minimum par passager dépasse le plafond mensuel",
  "Précisez qui bénéficie de la gratuité",
  "Sans gratuité, aucune éligibilité",
  "Précisez qui bénéficie de la réduction",
  "Sans réduction, aucune éligibilité",
  "Sans réduction, aucun prix payé par le passager",
  "Listez les zones exclues",
  "Sans exclusion, aucune zone",
  "Code invalide pour ce type de territoire",
  "La France entière se déclare avec le code XXXXX, pas 99100",
  "Renseignez au moins une incitation : montant conducteur, gratuité ou réduction du ticket",
  "Territoire RPC inconnu",
]);

// Messages français de l'API à partie variable (bornes, valeurs, codes).
const KNOWN_VIOLATION_PATTERNS = [
  /^Doit être compris entre \d+ et \d+$/,
  /^Au moins \d+ caractère\(s\) attendu\(s\)$/,
  /^Entre \d+ et \d+ (caractères|éléments) attendus$/,
  /^Valeur attendue parmi : [^\n]+$/,
  /^Année comprise entre \d+ et \d+$/,
  /^La campagne dure \d+ ans au maximum$/,
  /^Caractère non autorisé : U\+[0-9A-F]{4,6}$/,
  /^Opérateurs inconnus : [\d, ]+$/,
  /^Code inconnu dans le référentiel géographique pour le type \w+$/,
];

const isKnownViolation = (message: string) =>
  KNOWN_VIOLATIONS.has(message) || KNOWN_VIOLATION_PATTERNS.some((re) => re.test(message));

// Phrase lisible pour un message superstruct ; seuls les messages français connus de l'API sont relayés, sa borne brute (centimes) mise à part.
export const violationReason = (message: string): string => {
  if (/received: (null|undefined)$/.test(message)) return "valeur requise";
  const frRange = /^Doit être compris entre (\d+) et (\d+)$/.exec(message);
  if (frRange && Number(frRange[2]) >= MAX_INT_BOUND) return "nombre positif attendu";
  if (message.startsWith("Expected an integer")) return "nombre entier attendu";
  const range = /^Expected an? integer between `(\d+)` and `(\d+)`/.exec(message);
  if (range) {
    return Number(range[2]) >= MAX_INT_BOUND
      ? "nombre positif attendu"
      : `nombre entre ${range[1]} et ${range[2]} attendu`;
  }
  if (/^Expected an? array with a length between .* length of `0`/.test(message)) return "au moins une valeur requise";
  const size = SIZE.exec(message);
  if (size) {
    const [, type, min, max, received] = size.map((v, i) => (i < 2 ? v : Number(v)));
    if (received > max) return type === "array" ? `${max} valeurs maximum` : `${max} caractères maximum`;
    if (received === 0) return "valeur requise";
    if (received < min) return type === "array" ? `${min} valeurs minimum` : `au moins ${min} caractères`;
    return "valeur invalide";
  }
  if (message.startsWith("Expected a string matching `/^\\d{4}-")) return "date attendue (AAAA-MM-JJ)";
  if (message.startsWith("Expected a string matching `/^https")) return "adresse web attendue (https://…)";
  if (message.startsWith("Expected a string matching")) return "format invalide";
  if (message.startsWith("Expected one of")) return "valeur non reconnue";
  if (message.startsWith("Expected a value of type `boolean`")) return "oui ou non attendu";
  if (/^Expected an? string/.test(message)) return "texte attendu";
  if (message.startsWith("Expected ")) return "valeur invalide";
  return isKnownViolation(message) ? message.charAt(0).toLowerCase() + message.slice(1) : "valeur invalide";
};

// Champs des formulaires d'administration (utilisateurs, territoires, opérateurs).
export const COMMON_FIELD_LABELS: Record<string, string> = {
  email: "Adresse mail",
  firstname: "Prénom",
  lastname: "Nom",
  name: "Nom",
  siret: "SIRET",
  login_siret: "SIRET de connexion",
  role: "Rôle",
  operator_id: "Opérateur",
  territory_id: "Territoire",
  scopes: "Périmètres",
};

const MAX_LINES = 10;
const MAX_LINE_LENGTH = 300;

// Une ligne par champ (la première violation, la plus générale) ; `rules` traduit les règles croisées sans chemin.
export const violationLines = (
  violations: Violation[],
  labels: Record<string, string>,
  rules: Record<string, string> = {},
): string[] => {
  const lines = new Map<string, string>();
  for (const { path, message } of violations) {
    const [field] = path;
    const label = field ? (labels[field] ?? "Champ") : undefined;
    const line = label ? `${label} : ${violationReason(message)}` : (rules[message] ?? violationReason(message));
    const key = field ?? line;
    if (!lines.has(key)) lines.set(key, line.slice(0, MAX_LINE_LENGTH));
  }
  return [...lines.values()].slice(0, MAX_LINES);
};
