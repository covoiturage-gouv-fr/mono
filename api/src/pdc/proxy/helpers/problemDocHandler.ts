import { isAtLeast } from "@/lib/semver/isAtLeast.ts";
import type { NextFunction, Request, Response } from "dep:express";
import { formatRange, parse, satisfies, tryParseRange } from "@/lib/semver/index.ts";
import { problem, problemDoc, sendProblem } from "./problemDetails.ts";

// Versions < 3.5 ou non servies : route inconnue (next), comme avant l'ajout de la route.
export function problemDocHandler(served: string[]) {
  const versions = served.map((v) => parse(v));
  return (req: Request, res: Response, next: NextFunction): void => {
    const { api_version, slug } = req.params;
    const range = /^v3\.\d+$/.test(api_version) ? tryParseRange(api_version) : undefined;
    if (!range || !isAtLeast(formatRange(range), "3.5.0") || !versions.some((v) => satisfies(v, range))) {
      return next();
    }

    const doc = problemDoc(api_version, slug);
    if (!doc) return sendProblem(res, problem("not-found", "Ce type d'erreur n'existe pas."));

    res.set("Cache-Control", "public, max-age=86400").json(doc);
  };
}
