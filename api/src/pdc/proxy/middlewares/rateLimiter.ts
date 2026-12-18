import { isHardenedEnv } from "#/lib/env/hardened.ts";
import process from "node:process";
import type { Request, Response } from "express";
import rateLimit, {
  ipKeyGenerator,
  type Options as RateLimiterOptions,
  type RateLimitRequestHandler,
} from "express-rate-limit";
import RateLimitRedisStore from "rate-limit-redis";
import { Redis as RedisClient } from "ioredis";
import { problem, sendProblem, wantsProblem } from "../helpers/problemDetails.ts";
import { redis as redisConfig } from "#/config/connections.ts";

const minute = 60000;

// IPv6 regroupée en /56 (défaut de la lib).
export const ipRateLimitKey = (req: Request): string => ipKeyGenerator(req.ip ?? "", 56);

// Jeton opérateur valide : compteur par opérateur. Sinon par IP.
export function rateLimitKey(req: Request): string {
  const operatorId = Number(req.stateless?.user?.operator_id);
  if (Number.isSafeInteger(operatorId) && operatorId > 0) return `operator:${operatorId}`;
  return ipRateLimitKey(req);
}

// Le facteur desserre les limites pour les suites de tests, qui se connectent en rafale.
// En environnement durci il ne s'applique pas aux routes d'authentification : sinon une
// simple variable d'environnement annule la protection anti-bruteforce.
export function rateLimitFactor(scalable: boolean, env: Record<string, string | undefined> = process.env): number {
  // APP_ENV seul : l'image Node pose NODE_ENV=production, y compris pour l'e2e.
  if (!scalable && isHardenedEnv({ APP_ENV: env.APP_ENV })) return 1;
  const factor = parseFloat(env.APP_RATE_LIMIT_MAX_FACTOR ?? "1");
  return isNaN(factor) ? 1 : factor;
}

function redisStore(prefix: string): RateLimitRedisStore {
  const client = new RedisClient(redisConfig);
  return new RateLimitRedisStore({
    prefix,
    // @ts-expect-error - Known issue: the `call` function is not present in @types/ioredis
    sendCommand: (...args: string[]) => client.call(...args),
  });
}

export function rateLimiter(
  opts: Partial<RateLimiterOptions> = {},
  prefix = "rl",
  scalable = true,
): RateLimitRequestHandler {
  const options = {
    // Un store injecté (tests) n'ouvre aucune connexion Redis.
    store: opts.store ?? redisStore(prefix),
    windowMs: minute,
    max: 360,
    keyGenerator: rateLimitKey,
    handler(req: Request, res: Response) {
      if (wantsProblem(req)) return sendProblem(res, problem("too-many-requests"));
      res.status(429).json({
        error: { code: 429, message: "Too many requests" },
      });
    },
    ...opts,
  };

  options.max = Number(options.max) * rateLimitFactor(scalable);

  return rateLimit(options);
}

// shortcut for authentication routes
export function loginRateLimiter(
  opts: Partial<RateLimiterOptions> = {},
): RateLimitRequestHandler {
  return rateLimiter({ windowMs: 1 * minute, max: 5, ...opts }, "rl-login", false);
}

export function authRateLimiter(
  opts: Partial<RateLimiterOptions> = {},
): RateLimitRequestHandler {
  return rateLimiter({ windowMs: 1 * minute, max: 100, ...opts }, "rl-auth", false);
}

// Avant l'authentification des routes privées : par IP, au-dessus du cumul des seaux de deux opérateurs.
export function preAuthRateLimiter(
  opts: Partial<RateLimiterOptions> = {},
): RateLimitRequestHandler {
  return rateLimiter({ windowMs: 1 * minute, max: 30_000, keyGenerator: ipRateLimitKey, ...opts }, "rl-preauth");
}

// shortcut for /monitoring/honor route
export function monHonorCertificateRateLimiter(
  opts: Partial<RateLimiterOptions> = {},
): RateLimitRequestHandler {
  return rateLimiter(
    { windowMs: 1 * minute, max: 10, ...opts },
    "rl-monitoring-cert",
  );
}
