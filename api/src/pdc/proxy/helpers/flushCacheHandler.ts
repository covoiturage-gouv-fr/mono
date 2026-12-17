import type { Request, Response } from "express";
import { auditLog } from "#/pdc/proxy/audit.ts";
import type { CacheFlushResponse, CachePrefix } from "#/pdc/proxy/middlewares/cache/types.ts";
import { asyncHandler } from "./asyncHandler.ts";

export function flushCacheHandler(flush: (prefix: CachePrefix) => Promise<CacheFlushResponse>) {
  return asyncHandler(async (req: Request, res: Response) => {
    const prefix = (req.query.prefix as CachePrefix | undefined) || "*";
    const result = await flush(prefix);
    auditLog.info("cache:flush", { outcome: "ok", transport: "http", prefix });
    res.status(200).json(result);
  });
}
