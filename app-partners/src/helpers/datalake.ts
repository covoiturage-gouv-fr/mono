import { Config } from "@/config";

// Statistiques des campagnes servies par api-datalake (routes /partners authentifiées).
export const DATALAKE_PARTNERS_URL = `${Config.get<string>("next.public_datalake_base_url", "")}/partners`;

// Marge avant expiration : un jeton qui expire pendant la requête serait refusé.
const EXPIRY_MARGIN_MS = 30_000;

let cached: { token: string; expiresAt: number } | undefined;
let pending: Promise<string | Response> | undefined;

export const resetDatalakeToken = () => {
  cached = undefined;
  pending = undefined;
};

// Jeton court émis par l'API pour la session en cours ; une Response en cas de refus.
const fetchToken = async (): Promise<string | Response> => {
  const res = await fetch(`${Config.get<string>("next.public_api_url", "")}/auth/token`, {
    credentials: "include",
  });
  if (!res.ok) return res;
  const { token, expires_in } = (await res.json()) as { token: string; expires_in: number };
  cached = { token, expiresAt: Date.now() + expires_in * 1000 - EXPIRY_MARGIN_MS };
  return token;
};

const getToken = (): Promise<string | Response> => {
  if (cached && cached.expiresAt > Date.now()) return Promise.resolve(cached.token);
  pending ??= fetchToken().finally(() => (pending = undefined));
  return pending;
};

/**
 * fetch vers api-datalake avec le jeton de la session. Pas de cookie : dlk est une autre origine.
 * Un 401 du datalake (jeton expiré, clé tournée) relance une fois avec un jeton neuf ; un refus de
 * l'API (session perdue) est renvoyé tel quel, useApi le signale à l'AuthProvider.
 */
export const datalakeFetch = async (url: string | URL, init?: RequestInit): Promise<Response> => {
  for (let attempt = 0; ; attempt++) {
    const token = await getToken();
    if (token instanceof Response) return token;
    const headers = new Headers(init?.headers);
    headers.set("Authorization", `Bearer ${token}`);
    const res = await fetch(url, { ...init, headers, credentials: "omit" });
    if (res.status !== 401 || attempt > 0) return res;
    cached = undefined;
  }
};
