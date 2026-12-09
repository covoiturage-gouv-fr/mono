const TYPES: Record<string, string> = {
  string: "du texte",
  number: "un nombre",
  integer: "un entier",
  boolean: "un booléen",
  object: "un objet",
  array: "un tableau",
  null: "nul",
};

const COMPARISONS: Record<string, string> = {
  ">=": "supérieure ou égale à",
  "<=": "inférieure ou égale à",
  ">": "strictement supérieure à",
  "<": "strictement inférieure à",
};

// [motif du message ajv anglais, rendu français] ; premier motif qui correspond.
const AJV_RULES: [RegExp, (m: RegExpMatchArray) => string][] = [
  [/^must have required property '(.*)'$/s, (m) => `La propriété « ${m[1]} » est obligatoire.`],
  [/^must NOT have additional properties$/, () => "Propriété non autorisée."],
  [/^must match pattern "(.*)"$/s, (m) => `La valeur ne respecte pas le motif attendu ${m[1]}.`],
  [/^must match format "(.*)"$/s, (m) => `La valeur ne respecte pas le format « ${m[1]} ».`],
  [/^must be (string|number|integer|boolean|object|array|null)$/, (m) => `La valeur doit être ${TYPES[m[1]]}.`],
  [/^must be (>=|<=|>|<) (.+)$/, (m) => `La valeur doit être ${COMPARISONS[m[1]]} ${m[2]}.`],
  [/^must NOT have fewer than (\d+) characters$/, (m) => `La valeur doit contenir au moins ${m[1]} caractères.`],
  [/^must NOT have more than (\d+) characters$/, (m) => `La valeur doit contenir au plus ${m[1]} caractères.`],
  [/^must NOT have fewer than (\d+) items$/, (m) => `La liste doit contenir au moins ${m[1]} éléments.`],
  [/^must NOT have more than (\d+) items$/, (m) => `La liste doit contenir au plus ${m[1]} éléments.`],
  [/^must NOT have duplicate items/, () => "La liste ne doit pas contenir de doublons."],
  [/^must be equal to one of the allowed values$/, () => "La valeur doit être l'une des valeurs autorisées."],
  [/^must be equal to constant$/, () => "La valeur n'est pas celle attendue."],
  [/^must be multiple of (.+)$/, (m) => `La valeur doit être un multiple de ${m[1]}.`],
  [/^must NOT have fewer than (\d+) properties$/, (m) => `L'objet doit contenir au moins ${m[1]} propriétés.`],
  [/^must NOT have more than (\d+) properties$/, (m) => `L'objet doit contenir au plus ${m[1]} propriétés.`],
];

// Messages ajv (anglais) en français ; un message déjà rédigé par l'application est conservé.
export function frenchValidationMessage(message: string): string {
  for (const [pattern, render] of AJV_RULES) {
    const m = message.match(pattern);
    if (m) return render(m);
  }
  return /^must /.test(message) ? "La valeur est invalide." : message;
}

const DETAILS: Record<string, string> = {
  "Invalid permissions": "Vous n'avez pas les droits pour cette ressource.",
  "No permissions defined": "Aucun droit n'est défini pour cette ressource.",
  "No record has been updated": "Aucun trajet n'a été mis à jour : la ressource demandée n'existe pas.",
  "Start should be before end": "Le début doit être antérieur à la fin.",
  "End should be before now": "La fin ne peut pas être dans le futur.",
  "Operator ID is required in the request parameters":
    "L'identifiant de l'opérateur est obligatoire dans les paramètres de la requête.",
  "Missing action": "Action inconnue.",
};

// Messages dynamiques ; les dates restent telles que lancées (ISO).
const DETAIL_RULES: [RegExp, (m: RegExpMatchArray) => string][] = [
  [/^Start should be after (.+)$/s, (m) => `Le début doit être après le ${m[1]}.`],
  [/^End should be before (.+)$/s, (m) => `La fin doit être avant le ${m[1]}.`],
  [
    /^(driver|passenger)\.identity should have a phone or phone_trunc$/,
    (m) => `${m[1]}.identity doit avoir un phone ou un phone_trunc.`,
  ],
  [/^Operator ID mismatch: /, () => "L'identifiant de l'opérateur ne correspond pas à celui de votre compte."],
  [/^Service is not reachable from /, () => "Ce service n'est pas accessible depuis ce canal."],
  [/^territory not found \((.+)\)$/s, (m) => `Territoire introuvable (${m[1]}).`],
];

// Détail anglais connu en français ; autre détail (déjà français compris) conservé.
export function frenchDetail(detail: string): string {
  if (detail in DETAILS) return DETAILS[detail];
  for (const [pattern, render] of DETAIL_RULES) {
    const m = detail.match(pattern);
    if (m) return render(m);
  }
  return detail;
}
