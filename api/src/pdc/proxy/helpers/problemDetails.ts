import { isAtLeast } from "@/lib/semver/isAtLeast.ts";
import { Request, Response } from "dep:express";
import { STATUS_CODES } from "node:http";
import { frenchDetail, frenchValidationMessage } from "./frenchMessages.ts";
import { violationMessages } from "./violationMessages.ts";

export const PROBLEM_BASE_URL = "https://tech.covoiturage.beta.gouv.fr/problems/";
export const PROBLEM_CONTENT_TYPE = "application/problem+json";

// Catalogue RFC 9457 (v3.5+) : statut et titre fixes par type, publiés dans api-v3.5.yaml.
export const PROBLEMS = {
  "invalid-request": { status: 400, title: "Requête invalide", detail: "La requête est illisible ou mal formée." },
  "validation-error": {
    status: 400,
    title: "Erreur de validation",
    detail: "Les paramètres de la requête sont invalides.",
  },
  "unauthorized": { status: 401, title: "Authentification requise", detail: "Authentification requise ou invalide." },
  "forbidden": { status: 403, title: "Accès refusé", detail: "Vous n'avez pas les droits pour cette ressource." },
  "not-found": { status: 404, title: "Ressource introuvable", detail: "La ressource demandée n'existe pas." },
  "journey-already-exists": { status: 409, title: "Trajet déjà enregistré", detail: "Ce trajet est déjà enregistré." },
  "journey-canceled": { status: 409, title: "Trajet annulé", detail: "Ce trajet est annulé." },
  "quota-reached": { status: 409, title: "Quota atteint", detail: "Le quota de campagnes est atteint." },
  "campaign-conflict": {
    status: 409,
    title: "Conflit sur la campagne",
    detail: "L'opération est en conflit avec l'état de la campagne.",
  },
  "payload-too-large": {
    status: 413,
    title: "Requête trop volumineuse",
    detail: "Le corps de la requête dépasse la taille maximale autorisée.",
  },
  "terms-violation": {
    status: 422,
    title: "Trajet non conforme",
    detail: "Le trajet ne respecte pas les conditions d'enregistrement.",
  },
  "journey-expired": {
    status: 422,
    title: "Trajet trop ancien",
    detail: "Le départ du trajet date de plus de 24 heures.",
  },
  "too-many-requests": {
    status: 429,
    title: "Trop de requêtes",
    detail: "Trop de requêtes : réessayez dans quelques instants.",
  },
  "service-unavailable": {
    status: 503,
    title: "Service indisponible",
    detail: "Le service est momentanément indisponible : réessayez dans quelques instants.",
  },
} as const;

export type ProblemSlug = keyof typeof PROBLEMS;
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

export function sendProblem(res: Response, body: Problem): void {
  if (body.status === 503) res.set("Retry-After", String(RETRY_AFTER_SECONDS));
  res.set("Content-Type", PROBLEM_CONTENT_TYPE);
  res.status(body.status).json(body);
}
