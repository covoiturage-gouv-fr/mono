import { asyncHandler } from "#/pdc/proxy/helpers/asyncHandler.ts";
import { sessionRef } from "#/pdc/proxy/helpers/sessionRef.ts";
import type { ProConnectOIDCProvider } from "#/pdc/services/auth/providers/ProConnectOIDCProvider.ts";
import { errorCode, proconnectLog } from "#/pdc/services/auth/providers/proconnectLog.ts";
import type { Request, Response } from "express";

// POST : une navigation GET (image, lien) ne peut pas déclencher la déconnexion.
// Le front suit lui-même `redirect_url` (une redirection ne traverse pas un fetch cross-origin).
export function logoutRoute(provider: Pick<ProConnectOIDCProvider, "getLogoutUrl">, cookieName: string) {
  return asyncHandler(async (req: Request, res: Response) => {
    proconnectLog.info("logout start", {
      session: await sessionRef(req.sessionID),
      user_id: req.session?.user?._id,
    });
    const { id_token } = req.session?.auth || {};
    const { redirectUrl } = await provider.getLogoutUrl(typeof id_token === "string" ? id_token : undefined);
    req.session.destroy((err: Error) => {
      if (err) {
        proconnectLog.error("logout session destroy failed", { error: errorCode(err) });
      }
      res.clearCookie(cookieName);
      res.json({ redirect_url: String(redirectUrl) });
    });
  });
}

// Retour de ProConnect : la session a déjà été détruite par POST /auth/logout, on redirige seulement.
export function logoutCallbackRoute(appUrl: string) {
  return (_req: Request, res: Response) => {
    proconnectLog.info("logout callback");
    res.redirect(appUrl);
  };
}
