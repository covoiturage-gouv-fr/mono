import { asyncHandler } from "#/pdc/proxy/helpers/asyncHandler.ts";
import { ProConnectOIDCProvider } from "#/pdc/services/auth/providers/ProConnectOIDCProvider.ts";
import { newAttemptId, proconnectLog } from "#/pdc/services/auth/providers/proconnectLog.ts";
import type { Request, Response } from "express";

// Durée de la session anonyme le temps de l'aller-retour ProConnect ; le callback rend la durée normale.
export const LOGIN_SESSION_MAX_AGE = 10 * 60 * 1000;

export function loginRoute(
  provider: Pick<ProConnectOIDCProvider, "getLoginUrl">,
  requireMfa: boolean | undefined,
  appUrl: string,
) {
  return asyncHandler(async (req: Request, res: Response) => {
    // Déjà connecté : ne pas écraser l'état de la session en cours.
    if (req.session?.user) return res.redirect(appUrl);
    const { redirectUrl, state, nonce, codeVerifier } = await provider.getLoginUrl();
    // Jamais d'objet simple : sans touch(), express-session échouerait en fin de réponse.
    if (!req.session) throw new Error("session middleware missing");
    req.session.cookie.maxAge = LOGIN_SESSION_MAX_AGE;
    const attempt = newAttemptId();
    req.session.auth = { state, nonce, codeVerifier, attempt };
    proconnectLog.info("login start", { attempt, mfa_required: requireMfa });

    return res.redirect(String(redirectUrl));
  });
}
