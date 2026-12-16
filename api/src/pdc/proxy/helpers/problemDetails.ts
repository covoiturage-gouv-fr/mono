import { env_or_default } from "@/lib/env/index.ts";
import { isAtLeast } from "@/lib/semver/isAtLeast.ts";
import type { Request, Response } from "dep:express";
import { STATUS_CODES } from "node:http";
import { frenchDetail, frenchValidationMessage } from "./frenchMessages.ts";
import { violationMessages } from "./violationMessages.ts";

export const PROBLEM_BASE_URL = "https://tech.covoiturage.beta.gouv.fr/problems/";
export const DOCUMENTATION_URL = "https://tech.covoiturage.beta.gouv.fr/";
export const PROBLEM_CONTENT_TYPE = "application/problem+json";

// Catalogue RFC 9457 (v3.5+) : statut et titre fixes par type ; `from` = première version qui le sert (3.5.0 par défaut).
// `description` et `action` sont publiés par GET /:version/problems/:slug et repris dans les specs.
type Entry = { status: number; title: string; detail: string; description: string; action: string; from?: string };
const entries = {
  "invalid-request": {
    status: 400,
    title: "Requête invalide",
    detail: "La requête est illisible ou mal formée.",
    description: "Corps JSON illisible, corps qui n'est pas un objet JSON, chemin mal encodé.",
    action:
      "Corrigez la sérialisation (JSON valide, objet à la racine, URL correctement encodée) ; ne rejouez pas la requête telle quelle.",
  },
  "validation-error": {
    status: 400,
    title: "Erreur de validation",
    detail: "Les paramètres de la requête sont invalides.",
    description:
      "Un champ ne respecte pas le contrat d'interface (champ manquant, hors contrat, date de fin dans le futur, départ postérieur à l'arrivée).",
    action: "Corrigez chaque champ listé dans `errors`, puis renvoyez la requête.",
  },
  "unauthorized": {
    status: 401,
    title: "Authentification requise",
    detail: "Authentification requise ou invalide.",
    description: "Jeton absent, invalide, expiré ou révoqué ; clés d'API invalides sur `POST /auth/access_token`.",
    action:
      "Demandez un nouveau jeton avec `POST /auth/access_token` puis rejouez la requête ; si les clés d'API sont refusées, vérifiez-les.",
  },
  "forbidden": {
    status: 403,
    title: "Accès refusé",
    detail: "Vous n'avez pas les droits pour cette ressource.",
    description: "Le compte n'a pas le droit d'effectuer cette action ou d'accéder à cette ressource.",
    action:
      "Inutile de rejouer ; vérifiez que la clé d'API utilisée porte les droits de cette route, sinon contactez le support.",
  },
  "not-found": {
    status: 404,
    title: "Ressource introuvable",
    detail: "La ressource demandée n'existe pas.",
    description: "Ressource inconnue (trajet) ou route inconnue.",
    action: "Vérifiez l'identifiant ou le chemin appelé.",
  },
  "journey-already-exists": {
    status: 409,
    title: "Trajet déjà enregistré",
    detail: "Ce trajet est déjà enregistré.",
    description:
      "`operator_journey_id` déjà connu du RPC, y compris pour un trajet refusé en `422`. Corrigez-le avec `PATCH /journeys/{operator_journey_id}`.",
    action: "Ne renvoyez pas le trajet en `POST` ; si les données ont changé, utilisez `PATCH`.",
  },
  "journey-canceled": {
    status: 409,
    title: "Trajet annulé",
    detail: "Ce trajet est annulé.",
    description: "`PATCH` d'un trajet annulé (`canceled`).",
    action:
      "Un trajet annulé est définitif, ne le modifiez plus ; envoyez un nouveau trajet avec un autre `operator_journey_id` si besoin.",
  },
  "quota-reached": {
    status: 409,
    title: "Quota atteint",
    detail: "Le quota de campagnes est atteint.",
    description: "Création d'une campagne déclarée alors que l'auteur en a déjà 200 non supprimées.",
    action: "Supprimez des campagnes devenues inutiles avant d'en créer de nouvelles.",
    from: "3.6.0",
  },
  "campaign-conflict": {
    status: 409,
    title: "Conflit sur la campagne",
    detail: "L'opération est en conflit avec l'état de la campagne.",
    description:
      "Autre conflit sur une campagne déclarée : doublon pour ce territoire à cette date, campagne publiée ou modifiée depuis la lecture.",
    action:
      "Relisez la campagne (doublon, état publié ou version plus récente) puis réappliquez votre modification si elle a encore un sens.",
    from: "3.6.0",
  },
  "payload-too-large": {
    status: 413,
    title: "Requête trop volumineuse",
    detail: "Le corps de la requête dépasse la taille maximale autorisée.",
    description: "Corps de requête de plus de 2 Mo.",
    action: "Réduisez le corps de la requête.",
  },
  "terms-violation": {
    status: 422,
    title: "Trajet non conforme",
    detail: "Le trajet ne respecte pas les conditions d'enregistrement.",
    description:
      "Le payload respecte le contrat d'interface mais pas les Conditions Générales d'Utilisation. Le trajet est conservé avec le statut `terms_violation_error`.",
    action:
      "Lisez `terms_violation_labels` pour connaître les motifs ; le trajet est conservé, corrigez-le avec `PATCH` si l'erreur vient de vos données.",
  },
  "journey-expired": {
    status: 422,
    title: "Trajet trop ancien",
    detail: "Le départ du trajet date de plus de 24 heures.",
    description: "Le départ date de plus de 24 h (motif `expired`). Sur `PATCH`, le trajet n'est pas modifié.",
    action:
      "Envoyez les trajets dans les 24 h suivant leur départ ; un trajet plus ancien ne peut pas être enregistré.",
  },
  "too-many-requests": {
    status: 429,
    title: "Trop de requêtes",
    detail: "Trop de requêtes : réessayez dans quelques instants.",
    description: "Limite de débit dépassée.",
    action:
      "Attendez le délai indiqué par l'en-tête `Retry-After` (secondes jusqu'au renouvellement du quota) puis reprenez à un rythme plus faible.",
  },
  "service-unavailable": {
    status: 503,
    title: "Service indisponible",
    detail: "Le service est momentanément indisponible : réessayez dans quelques instants.",
    description:
      "Vérification du jeton ou service momentanément impossible, ou maintenance. La réponse porte l'en-tête `Retry-After: 5` (secondes).",
    action: "Réessayez après `Retry-After`, avec un délai croissant en cas d'échecs répétés.",
  },
} satisfies Record<string, Entry>;
export const PROBLEMS: Record<keyof typeof entries, Entry> = entries;

export type ProblemSlug = keyof typeof entries;
export type Problem = { type: string; title: string; status: number; detail: string; [extension: string]: unknown };

const DEFAULT_SLUG: Record<number, ProblemSlug> = {
  400: "validation-error",
  401: "unauthorized",
  403: "forbidden",
  404: "not-found",
  409: "campaign-conflict",
  413: "payload-too-large",
  422: "terms-violation",
  429: "too-many-requests",
  503: "service-unavailable",
};

const RETRY_AFTER_SECONDS = 5;

export const internalProblem = (): Problem => ({
  type: "about:blank",
  title: "Internal Server Error",
  status: 500,
  detail: "Une erreur interne est survenue.",
});

// La version se lit dans le premier segment du chemin : seul repère avant routage (404, 401, 429, corps illisible).
export function requestApiVersion(req: Request): string | undefined {
  return req.originalUrl?.split("?")[0].split("/")[1] || undefined;
}

export const wantsProblem = (req: Request): boolean => isAtLeast(requestApiVersion(req), "3.5.0");

export function problem(slug: ProblemSlug, detail?: string, extension: Record<string, unknown> = {}): Problem {
  const { status, title, detail: fallback } = PROBLEMS[slug];
  return { type: PROBLEM_BASE_URL + slug, title, status, detail: detail ?? fallback, ...extension };
}

// « /chemin: message » (ajv) ou « champ.sous.champ : message » (campagnes) devient { field: "/json/pointer", message }.
function validationErrors(list: string[]): { field: string; message: string }[] {
  return list.map((line) => {
    const [, path = "", message = line] = line.match(/^(\S*)\s?: (.*)$/s) ?? [];
    const field = !path || path.startsWith("/") ? path : "/" + path.replaceAll(".", "/");
    return { field, message: frenchValidationMessage(message) };
  });
}

type ProblemError = {
  httpCode?: number;
  message?: string;
  rpcError?: { code?: number; data?: unknown };
  problem?: { type: string; detail?: string };
};

// Erreur applicative (ILOS ou autre) vers un problème ; 5xx masqué, 503 conservé.
export function problemFromError(e: unknown, options: { slug?: ProblemSlug } = {}): Problem {
  const err = (typeof e === "object" && e !== null ? e : {}) as ProblemError;
  const status = err.httpCode || 500;
  if (status === 503) return problem("service-unavailable");
  if (status >= 500) return internalProblem();

  const slug = (err.problem?.type as ProblemSlug | undefined) ?? options.slug ?? DEFAULT_SLUG[status];
  if (!slug || !(slug in PROBLEMS)) {
    return { type: "about:blank", title: STATUS_CODES[status] ?? "Error", status, detail: err.message ?? "" };
  }

  const data = violationMessages(err.rpcError?.data);
  if (Array.isArray(data)) return problem(slug, err.problem?.detail, { errors: validationErrors(data) });
  // Le message d'un 401 vient de la bibliothèque de jetons : jamais relayé.
  if (typeof data === "string") {
    return problem(slug, err.problem?.detail ?? (slug === "unauthorized" ? undefined : frenchDetail(data)));
  }
  if (data) return problem(slug, err.problem?.detail, data);
  return problem(slug, err.problem?.detail);
}

// Racine de l'API publique (APP_API_URL : démo sur l'hôte démo), lue à chaque appel.
const publicApiUrl = () => env_or_default("APP_API_URL", "http://localhost:8080").replace(/\/+$/, "");

// v3.5+ : le type se résout sur l'API elle-même, avec la version de la requête.
export function problemTypeUri(version: string, slug: ProblemSlug): string {
  return `${publicApiUrl()}/${version}/problems/${slug}`;
}

const SLUG_URI = new RegExp(`^${PROBLEM_BASE_URL.replaceAll(".", "\\.")}([a-z-]+)$`);
const DOC_VERSION = /^v3\.\d+$/;

// Réécrit le type canonique du catalogue en URI de l'API ; `about:blank` et les versions anormales restent tels quels.
function withResolvableType(res: Response, body: Problem): Problem {
  const version = res.req ? requestApiVersion(res.req) : undefined;
  const slug = SLUG_URI.exec(body.type)?.[1] as ProblemSlug | undefined;
  if (!version || !DOC_VERSION.test(version) || !slug || !wantsProblem(res.req)) return body;
  return { ...body, type: problemTypeUri(version, slug) };
}

export type ProblemDoc = Pick<Problem, "type" | "title" | "status"> & {
  description: string;
  action: string;
  documentation: string;
};

// Fiche publique d'un type d'erreur ; undefined si la version ne le sert pas.
export function problemDoc(version: string, slug: string): ProblemDoc | undefined {
  if (!Object.hasOwn(PROBLEMS, slug)) return undefined;
  const { status, title, description, action, from } = PROBLEMS[slug as ProblemSlug];
  if (!isAtLeast(version, from ?? "3.5.0")) return undefined;
  return {
    type: problemTypeUri(version, slug as ProblemSlug),
    title,
    status,
    description,
    action,
    documentation: `${DOCUMENTATION_URL}#problem-${slug}`,
  };
}

export function sendProblem(res: Response, original: Problem): void {
  const body = withResolvableType(res, original);
  if (body.status === 503) res.set("Retry-After", String(RETRY_AFTER_SECONDS));
  res.set("Content-Type", PROBLEM_CONTENT_TYPE);
  res.status(body.status).json(body);
}
