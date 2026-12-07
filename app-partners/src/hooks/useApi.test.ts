import {
  AUTH_UNAUTHORIZED_EVENT,
  ApiError,
  apiErrorKind,
  apiErrorMessage,
  errorKind,
  isServiceUnavailable,
  parseBody,
  signalUnauthorized,
  toUserError,
  UNREACHABLE_MESSAGE,
  VALIDATION_FALLBACK,
} from "@/hooks/useApi";
import { afterEach, describe, expect, it, vi } from "vitest";

describe("signalUnauthorized", () => {
  afterEach(() => vi.unstubAllGlobals());

  it("dispatche l'événement sur window", () => {
    const target = new EventTarget();
    vi.stubGlobal("window", target);
    const received: string[] = [];
    target.addEventListener(AUTH_UNAUTHORIZED_EVENT, (e) => received.push(e.type));

    signalUnauthorized();

    expect(received).toEqual([AUTH_UNAUTHORIZED_EVENT]);
  });

  it("ne plante pas hors navigateur", () => {
    expect(() => signalUnauthorized()).not.toThrow();
  });
});

describe("apiErrorMessage", () => {
  it("traduit les statuts d'accès sans relayer le corps", () => {
    expect(apiErrorMessage(401, { message: "jwt expired" })).toBe("Votre session a expiré, reconnectez-vous.");
    expect(apiErrorMessage(403, { message: "Forbidden" })).toBe(
      "Vous n'avez pas les droits nécessaires pour cette action.",
    );
    expect(apiErrorMessage(404, "not found")).toBe("Élément introuvable.");
  });

  it("impose un message fixe sur 429, edge (texte brut) ou API (JSON)", () => {
    const message = "Trop de requêtes, réessayez dans quelques instants.";
    expect(apiErrorMessage(429, "local_rate_limited")).toBe(message);
    expect(apiErrorMessage(429, { error: { code: 429, message: "Too many requests" } })).toBe(message);
  });

  it("ne relaie jamais le corps d'une 5xx et n'expose aucun code HTTP", () => {
    expect(apiErrorMessage(500, { message: "relation users does not exist" })).toBe(
      "Une erreur technique est survenue. Réessayez plus tard.",
    );
    expect(apiErrorMessage(503, "overloaded")).toBe(
      "Le service est momentanément indisponible. Réessayez dans quelques instants.",
    );
  });

  it("traduit les violations d'une 400 ou 422 sans relayer l'anglais", () => {
    expect(apiErrorMessage(400, ["email : Expected a string matching `/^a$/` but received \"x\""])).toBe(
      "Adresse mail : format invalide",
    );
    expect(apiErrorMessage(422, ["firstname : Expected a string, but received: null"])).toBe("Prénom : valeur requise");
  });

  it("ne relaie jamais le corps d'une 4xx, repli français", () => {
    expect(apiErrorMessage(400, "Invalid params")).toBe(VALIDATION_FALLBACK);
    expect(apiErrorMessage(400, { message: "email already used" })).toBe(VALIDATION_FALLBACK);
    expect(apiErrorMessage(400, undefined)).toBe(VALIDATION_FALLBACK);
    expect(apiErrorMessage(422, [1, 2])).toBe(VALIDATION_FALLBACK);
  });

  it("traduit le conflit", () => {
    expect(apiErrorMessage(409, "Conflict")).toBe("Cet élément existe déjà ou est en conflit avec un autre.");
  });
});

describe("apiErrorKind", () => {
  it("classe les statuts", () => {
    expect(apiErrorKind(401)).toBe("unauthorized");
    expect(apiErrorKind(403)).toBe("forbidden");
    expect(apiErrorKind(404)).toBe("notFound");
    expect(apiErrorKind(400)).toBe("validation");
    expect(apiErrorKind(422)).toBe("validation");
    expect(apiErrorKind(429)).toBe("rateLimited");
    expect(apiErrorKind(503)).toBe("unavailable");
    expect(apiErrorKind(500)).toBe("server");
  });

  it("errorKind reconnaît ApiError et le réseau injoignable", () => {
    expect(errorKind(new ApiError("x", 404))).toBe("notFound");
    expect(errorKind(toUserError(new TypeError("Failed to fetch")))).toBe("network");
    expect(errorKind(new Error("x"))).toBeUndefined();
  });
});

describe("parseBody", () => {
  it("parse le JSON, garde le texte brut sinon, undefined si vide", () => {
    expect(parseBody('{"a":1}')).toEqual({ a: 1 });
    expect(parseBody("Bad Gateway")).toBe("Bad Gateway");
    expect(parseBody("")).toBeUndefined();
  });
});

describe("isServiceUnavailable", () => {
  it("vrai pour un ApiError 503 et pour le service injoignable", () => {
    expect(isServiceUnavailable(new ApiError("x", 503))).toBe(true);
    expect(isServiceUnavailable(toUserError(new TypeError("Failed to fetch")))).toBe(true);
  });

  it("faux pour les autres statuts et erreurs", () => {
    expect(isServiceUnavailable(new ApiError("x", 500))).toBe(false);
    expect(isServiceUnavailable(new Error("x"))).toBe(false);
    expect(isServiceUnavailable(null)).toBe(false);
  });

  it("ApiError conserve le statut", () => {
    expect(new ApiError("x", 503).status).toBe(503);
  });
});

describe("toUserError", () => {
  it("remplace le TypeError réseau de fetch par un message français", () => {
    expect(toUserError(new TypeError("Failed to fetch")).message).toBe(UNREACHABLE_MESSAGE);
  });

  it("traite le délai dépassé comme un service injoignable", () => {
    expect(toUserError(new DOMException("timeout", "TimeoutError")).message).toBe(UNREACHABLE_MESSAGE);
  });

  it("garde une Error et enveloppe le reste", () => {
    const e = new Error("refus");
    expect(toUserError(e)).toBe(e);
    expect(toUserError("boom").message).toBe("boom");
  });
});
