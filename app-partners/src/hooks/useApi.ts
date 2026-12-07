import { COMMON_FIELD_LABELS, parseViolations, violationLines } from "@/helpers/apiViolations";
import { useCallback, useEffect, useRef, useState } from "react";

interface PaginateAPIResponse<T> {
  meta?: { totalPages: number };
  data?: T[];
}

type ApiResponse<T> = PaginateAPIResponse<T> | T;

export const UNREACHABLE_MESSAGE = "Le service est momentanément injoignable. Réessayez dans quelques instants.";

// Une requête sans réponse après ce délai est abandonnée et traitée comme un service injoignable.
export const REQUEST_TIMEOUT_MS = 15000;

export const requestSignal = (): AbortSignal => AbortSignal.timeout(REQUEST_TIMEOUT_MS);

export type ApiErrorKind =
  | "unauthorized"
  | "forbidden"
  | "notFound"
  | "validation"
  | "rateLimited"
  | "unavailable"
  | "server"
  | "network";

export const apiErrorKind = (status: number): ApiErrorKind => {
  switch (status) {
    case 401:
      return "unauthorized";
    case 403:
      return "forbidden";
    case 404:
      return "notFound";
    case 429:
      return "rateLimited";
    case 503:
      return "unavailable";
    default:
      return status >= 500 ? "server" : "validation";
  }
};

// Erreur HTTP : le statut permet aux composants de distinguer un 503 d'une autre panne sans lire le texte.
export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
    this.name = "ApiError";
  }

  get kind(): ApiErrorKind {
    return apiErrorKind(this.status);
  }
}

export const isServiceUnavailable = (e: unknown): boolean =>
  (e instanceof ApiError && e.status === 503) || (e instanceof Error && e.message === UNREACHABLE_MESSAGE);

// Session perdue (401) : AuthProvider écoute cet événement et revérifie /auth/me.
export const AUTH_UNAUTHORIZED_EVENT = "auth:unauthorized";

export const signalUnauthorized = () => {
  if (typeof window === "undefined") return;
  window.dispatchEvent(new Event(AUTH_UNAUTHORIZED_EVENT));
};

// fetch rejette un TypeError anglophone quand le serveur ne répond pas : on parle français à l'utilisateur.
// Le délai dépassé (TimeoutError) est traité comme un réseau injoignable.
export const toUserError = (e: unknown): Error =>
  e instanceof TypeError || (e instanceof DOMException && e.name === "TimeoutError")
    ? new Error(UNREACHABLE_MESSAGE)
    : e instanceof Error
      ? e
      : new Error(String(e));

export const errorKind = (e: unknown): ApiErrorKind | undefined =>
  e instanceof ApiError ? e.kind : e instanceof Error && e.message === UNREACHABLE_MESSAGE ? "network" : undefined;

export const VALIDATION_FALLBACK = "La demande n'a pas pu être traitée. Vérifiez les informations saisies.";

// Le corps de l'API est en anglais : seules les violations de champ sont traduites, jamais relayées telles quelles.
export const apiErrorMessage = (status: number, body: unknown): string => {
  switch (status) {
    case 401:
      return "Votre session a expiré, reconnectez-vous.";
    case 403:
      return "Vous n'avez pas les droits nécessaires pour cette action.";
    case 404:
      return "Élément introuvable.";
    case 409:
      return "Cet élément existe déjà ou est en conflit avec un autre.";
    case 429:
      return "Trop de requêtes, réessayez dans quelques instants.";
    default:
      if (status === 503) return "Le service est momentanément indisponible. Réessayez dans quelques instants.";
      if (status >= 500) return "Une erreur technique est survenue. Réessayez plus tard.";
      if (status === 400 || status === 422) {
        const violations = parseViolations(body);
        const lines = violations ? violationLines(violations, COMMON_FIELD_LABELS) : [];
        if (lines.length > 0) return lines.join("\n");
      }
      return VALIDATION_FALLBACK;
  }
};

export const parseBody = (text: string): unknown => {
  if (!text) return undefined;
  try {
    return JSON.parse(text);
  } catch {
    return text;
  }
};

export const useApi = <T>(url: string | URL, paginate = false, init?: RequestInit, reloadDependency?: unknown) => {
  const [data, setData] = useState<T>();
  const [error, setError] = useState<Error | null>(null);
  const [loading, setLoading] = useState<boolean>(true);
  // Seule la dernière requête écrit l'état : une réponse plus lente d'une URL précédente est ignorée.
  const lastRequest = useRef(0);
  const fetchData = useCallback(async () => {
    const request = ++lastRequest.current;
    const isStale = () => request !== lastRequest.current;
    try {
      setError(null);
      setLoading(true);
      const response = await fetch(url, { ...init, credentials: "include", signal: requestSignal() });
      const text = await response.text();
      if (isStale()) return;
      const parsed = parseBody(text);
      if (!response.ok) {
        if (response.status === 401) signalUnauthorized();
        throw new ApiError(apiErrorMessage(response.status, parsed), response.status);
      }
      const res = (typeof parsed === "object" ? parsed : null) as ApiResponse<T> | null;

      if (paginate && ((res as PaginateAPIResponse<T> | null)?.meta?.totalPages ?? 0) > 1) {
        const paginateResponse = res as PaginateAPIResponse<T>;

        setData({
          meta: paginateResponse.meta,
          data: paginateResponse.data,
        } as T);
      } else {
        setData((res ?? undefined) as T | undefined);
      }
    } catch (e) {
      if (isStale()) return;
      setError(toUserError(e));
      setData(undefined);
    } finally {
      if (!isStale()) setLoading(false);
    }
  }, [url, init, paginate]);
  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect -- chargement de données : loading/error remis à zéro avant la requête
    void fetchData();
  }, [fetchData, reloadDependency]);
  return { data, error, loading, refetch: fetchData };
};
