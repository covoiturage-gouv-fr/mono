import type { KernelInterface } from "#/ilos/common/index.ts";
import type { NextFunction, Request, RequestHandler, Response } from "express";
import { asyncHandler } from "./asyncHandler.ts";
import { castContext } from "./castContext.ts";
import { answer } from "./registerExpressRoute.ts";

// Compteur d'attestations : 201 {saved:true} si enregistré, sinon l'erreur (400, 403) au format JSON-RPC.
export function honorRoute(kernel: KernelInterface): RequestHandler {
  return asyncHandler(async (req: Request, res: Response, _next: NextFunction) => {
    const { type, employer } = req.body ?? {};
    await answer(
      res,
      { successHttpCode: 201, rpcAnswerOnFailure: true, responseFn: async (r: Response) => void r.json({ saved: true }) },
      () => kernel.call("honor:save", { type, employer }, castContext({ permissions: ["common.honor.save"] })),
      false,
    );
  });
}
