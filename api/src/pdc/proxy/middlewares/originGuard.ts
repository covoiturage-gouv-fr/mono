import bodyParser from "body-parser";
import type { NextFunction, Request, RequestHandler, Response } from "express";
import { problem, sendProblem, wantsProblem } from "../helpers/problemDetails.ts";

const UNSAFE_METHODS = new Set(["POST", "PUT", "PATCH", "DELETE"]);

export type OriginGuardOptions = {
  // Origines autorisées par le CORS (`proxy.cors`)
  origins: readonly string[];
  sessionName: string;
};

// Content-Length: 0 (fetch sans corps) ne compte pas comme un corps.
function hasBody(req: Request): boolean {
  return req.headers["transfer-encoding"] !== undefined || Number(req.headers["content-length"] ?? 0) > 0;
}

function hasCookie(req: Request, name: string): boolean {
  return (req.headers.cookie ?? "").split(";").some((c) => c.trim().startsWith(`${name}=`));
}

// Requêtes sans Authorization : corps JSON seulement ; avec le cookie de session, Origin autorisée exigée.
export function originGuard({ origins, sessionName }: OriginGuardOptions) {
  const allowed = new Set(origins);

  return (req: Request, res: Response, next: NextFunction) => {
    if (!UNSAFE_METHODS.has(req.method) || req.headers.authorization) return next();

    if (hasBody(req) && !req.is("application/json")) {
      if (wantsProblem(req)) {
        return sendProblem(res, {
          type: "about:blank",
          title: "Unsupported Media Type",
          status: 415,
          detail: "Le corps de la requête doit être en application/json.",
        });
      }
      return res.status(415).json({ code: 415, error: "Unsupported Media Type" });
    }

    if (hasCookie(req, sessionName) && !allowed.has(req.headers.origin ?? "")) {
      if (wantsProblem(req)) return sendProblem(res, problem("forbidden", "Origine de la requête non autorisée."));
      return res.status(403).json({ code: 403, error: "Forbidden" });
    }

    return next();
  };
}

// Garde d'origine avant toute lecture du corps ; JSON seulement (aucune route ne lit de formulaire).
export function bodyMiddlewares(options: OriginGuardOptions): RequestHandler[] {
  return [
    originGuard(options),
    bodyParser.json({ limit: "2mb" }),
    // body-parser 2 laisse req.body à undefined sans corps ; les handlers attendent un objet
    (req: Request, _res: Response, next: NextFunction) => {
      req.body ??= {};
      next();
    },
  ];
}
