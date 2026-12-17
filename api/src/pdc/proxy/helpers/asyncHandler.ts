import type { NextFunction, Request, RequestHandler, Response } from "express";

export function asyncHandler(fn: (req: Request, res: Response, next: NextFunction) => unknown): RequestHandler {
  return (req, res, next): Promise<unknown> => Promise.resolve(fn(req, res, next)).catch(next);
}
