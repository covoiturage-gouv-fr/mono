import { NextFunction, Request, Response } from "dep:express";

export function notFoundMiddleware(_req: Request, res: Response, _next: NextFunction): void {
  res.status(404).json({ id: 1, jsonrpc: "2.0", error: { code: 404, data: "NotFound", message: "Not Found" } });
}
