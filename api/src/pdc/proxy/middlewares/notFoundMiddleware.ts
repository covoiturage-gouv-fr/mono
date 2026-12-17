import type { NextFunction, Request, Response } from "dep:express";
import { problem, sendProblem, wantsProblem } from "../helpers/problemDetails.ts";

export function notFoundMiddleware(req: Request, res: Response, _next: NextFunction): void {
  if (wantsProblem(req)) return sendProblem(res, problem("not-found", "La route demandée n'existe pas."));
  res.status(404).json({ id: 1, jsonrpc: "2.0", error: { code: 404, data: "NotFound", message: "Not Found" } });
}
