// create Redis connection
import { ForbiddenException } from "#/ilos/common/index.ts";
import type { NextFunction, Request, Response } from "express";

import { taggedLogger } from "#/lib/logger/tagged.ts";
import { safeCompare } from "#/lib/crypto/safeCompare.ts";
import { cacheStore } from "./cache/redis.ts";
import { deflate, getKey, inflate } from "./cache/transformers.ts";
import type {
  CacheFlushResponse,
  CacheMiddleware,
  CachePrefix,
  CacheStore,
  GlobalCacheConfig,
  RouteCacheConfig,
  StoreConnection,
} from "./cache/types.ts";
import { CacheTTL } from "./cache/types.ts";
import { validate } from "./cache/validators.ts";

const log = taggedLogger("[cache]");

const defaultGlobalConfig: GlobalCacheConfig = {
  authorizedMethods: ["HEAD", "GET"],
  authToken: "",
  enabled: true,
  gzipped: true,
  prefix: "routecache",
  driver: null,
};

const defaultRouteConfig: RouteCacheConfig = {
  prefix: "default",
  ttl: CacheTTL.MINUTE,
};

export {
  type CacheFlushResponse,
  type CacheMiddleware,
  type CachePrefix,
  CacheTTL,
  type GlobalCacheConfig,
  type RouteCacheConfig,
  type StoreConnection,
};

export function cacheMiddleware(
  userGlobalConfig: Partial<GlobalCacheConfig> = {},
): CacheMiddleware {
  const globalConfig = { ...defaultGlobalConfig, ...userGlobalConfig };
  const store: CacheStore = cacheStore(globalConfig);

  return {
    set(userRouteConfig: Partial<RouteCacheConfig> = {}) {
      const routeConfig: RouteCacheConfig = {
        ...defaultRouteConfig,
        ...userRouteConfig,
      };

      // On disabled cache, set the header for user feedback and skip
      if (!globalConfig.enabled || !globalConfig.driver) {
        return async (
          _req: Request,
          res: Response,
          next: NextFunction,
        ): Promise<void> => {
          res.setHeader("X-Route-Cache", "disabled");
          next();
        };
      }

      return async (
        req: Request,
        res: Response,
        next: NextFunction,
      ): Promise<void> => {
        const { isValid, errors, warnings, headers } = await validate({
          globalConfig,
          routeConfig,
          req,
          res,
        });
        if (!isValid) {
          for (const [key, value] of headers.entries()) {
            res.setHeader(key, value);
          }

          for (const warn of warnings.values()) {
            log.warn("skipped", { path: req.path, reason: warn.message });
          }

          for (const error of errors.values()) {
            log.error("invalid", { path: req.path, reason: error.message });
          }

          next();
          return;
        }

        // check if the key exists, then return the value
        // or call the next middleware and store the response
        const key = await getKey(req, res, globalConfig, routeConfig);
        const buf = await store.get(key);
        const ttl = await store.ttl(key);

        // return the cached value
        if (buf) {
          res.setHeader("X-Route-Cache", "HIT");
          res.setHeader("X-Route-Cache-TTL", ttl as number);

          const acceptGzip = (req.header("accept-encoding") || "").includes(
            "gzip",
          );
          if (acceptGzip && globalConfig.gzipped) {
            res.setHeader("Content-Encoding", "gzip");
            res.setHeader("Content-Type", "application/json; charset=utf-8");
            res.send(buf);
          } else {
            res.setHeader("Content-Type", "application/json; charset=utf-8");
            res.send(inflate(buf));
          }

          return;
        }

        // process the request and cache the response
        res.setHeader("X-Route-Cache", "MISS");

        // patch the res.send function to intercept the response
        const _res_send = res.send;
        res.send = (data: string, ...args) => {
          store.set(key, deflate(data), routeConfig.ttl);
          _res_send.apply(res, [data, ...args]);
          return res;
        };

        next();
      };
    },

    auth() {
      // async signature kept for CacheMiddleware type; body is sync, next(err) not throw (Express 4 doesn't catch async throws)
      return async (
        req: Request,
        _res: Response,
        next: NextFunction,
      ): Promise<void> => {
        const token = String(globalConfig.authToken ?? "");
        const header = req.headers["x-route-cache-auth"];

        if (token === "") {
          return next(new Error("Please set APP_ROUTECACHE_AUTHTOKEN"));
        }

        if (typeof header !== "string" || !safeCompare(token, header)) {
          return next(new ForbiddenException(`Invalid X-Route-Cache-Auth header`));
        }

        next();
      };
    },

    async flush(prefix: CachePrefix = "*"): Promise<CacheFlushResponse> {
      const userPrefix = prefix === "*" ? "*" : `${prefix}:*`;
      const pattern = `${globalConfig.prefix}:${userPrefix}`;
      const keys = await store.scan(pattern) as Set<string>;
      if (keys && keys.size) await store.del(keys);

      log.debug("flush", { pattern, keys: keys.size });

      return {
        size: keys.size,
        pattern,
      };
    },
  };
}
