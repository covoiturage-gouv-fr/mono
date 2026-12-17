import type { ContextType, KernelInterface, RouteParams } from "#/ilos/common/index.ts";
import { asyncHandler } from "#/pdc/proxy/helpers/asyncHandler.ts";
import { formatRouteError } from "#/pdc/proxy/helpers/formatRouteError.ts";
import { sessionRef } from "#/pdc/proxy/helpers/sessionRef.ts";
import { setSentryUser } from "#/pdc/proxy/helpers/setSentryUser.ts";
import { isAtLeast } from "#/lib/semver/isAtLeast.ts";
import { type Problem, sendProblem } from "#/pdc/proxy/helpers/problemDetails.ts";
import { preAuthRateLimiter, rateLimiter } from "#/pdc/proxy/middlewares/rateLimiter.ts";
import type { Express, NextFunction, Request, RequestHandler, Response } from "express";
import { formatRange, parse, satisfies, tryParseRange } from "#/lib/semver/index.ts";
import { versions } from "../config/API_VERSION.ts";
import { authGuard, requireUser } from "../middlewares/authGuard.ts";

// Configure this here: ../config/API_VERSION.ts
const SUPPORTED_VERSIONS = versions.map((v) => parse(v));
const defaultParams: Required<Pick<RouteParams, "successHttpCode" | "rateLimiter">> = {
  successHttpCode: 200,
  rateLimiter: {
    key: "rl",
    limit: 360,
    windowMinute: 1,
  },
};

// Une seule instance pour toutes les routes : un seul client Redis.
let preAuth: RequestHandler | undefined;

// Route privée : compteur par IP avant l'authentification (les 401 comptent), compteur de la route après.
export function privateRouteGuards(
  guards: { preAuth: RequestHandler; auth: RequestHandler[]; limiter: RequestHandler },
): RequestHandler[] {
  return [guards.preAuth, ...guards.auth, guards.limiter];
}

export function registerExpressRoute(
  app: Express,
  kernel: KernelInterface,
  params: Omit<RouteParams, "action"> & Required<Pick<RouteParams, "action">>,
) {
  const rateLimiterParams = params.rateLimiter || defaultParams.rateLimiter;
  const limiter = rateLimiter({
    windowMs: rateLimiterParams.windowMinute * 60_000,
    max: rateLimiterParams.limit,
  }, rateLimiterParams.key);
  const middlewares = params.public ? [limiter] : privateRouteGuards({
    preAuth: preAuth ??= preAuthRateLimiter(),
    auth: [authGuard(kernel), requireUser()],
    limiter,
  });

  const path = `/:api_version/${params.path}`.replaceAll("//", "/");
  (app as unknown as Record<string, (path: string, handlers: RequestHandler[]) => void>)
    [params.method.toLocaleLowerCase()](path, [
      ...middlewares,
      routeHandler(kernel, params),
    ]);
}

// Traitement de la route après les garde-fous (limiteurs, authentification).
export function routeHandler(
  kernel: KernelInterface,
  params: Omit<RouteParams, "action"> & Required<Pick<RouteParams, "action">>,
): RequestHandler {
  return asyncHandler(async (req: Request, res: Response, _next: NextFunction) => {
    const user = req.session?.user || req.stateless?.user || {};
    setSentryUser(req);
    const { api_version, ...rparams } = req.params;

    const versionRange = tryParseRange(api_version);
    if (!versionRange) {
      return res.status(404).end();
    }
    if (!SUPPORTED_VERSIONS.some((version) => satisfies(version, versionRange))) {
      return res.status(404).end();
    }
    const rawAnswers = isAtLeast(formatRange(versionRange), "3.5.0");
    const p = params.actionParamsFn ? await params.actionParamsFn(req) : { ...req.query, ...req.body, ...rparams };
    const ctxt: ContextType = params.actionContextFn ? await params.actionContextFn(req) : {
      channel: {
        service: "proxy",
        transport: "http",
      },
      call: {
        user,
        api_version_range: formatRange(versionRange),
        // Seulement avec un utilisateur en session : sinon express-session tire un id neuf à chaque requête.
        metadata: { session: req.session?.user ? await sessionRef(req.sessionID) : undefined },
      },
    };
    return answer(res, params, () => kernel.call(params.action, p, ctxt), rawAnswers);
  });
}

// v3.5+ : réponse brute et erreurs RFC 9457 ; avant, l'enveloppe JSON-RPC suit les drapeaux rpcAnswer* de la route.
export async function answer(
  res: Response,
  params: Pick<RouteParams, "successHttpCode" | "responseFn" | "rpcAnswerOnSuccess" | "rpcAnswerOnFailure">,
  run: () => Promise<unknown>,
  rawAnswers: boolean,
) {
  try {
    const response = await run();
    res.status(params.successHttpCode || defaultParams.successHttpCode);
    if (params.responseFn) {
      return await params.responseFn(res, response);
    }
    if (params.rpcAnswerOnSuccess && !rawAnswers) {
      return res.json({
        jsonrpc: "2.0",
        id: 1,
        result: response,
      });
    }
    if (response) {
      return res.json(response);
    }
    return res.end();
  } catch (e) {
    const { status, body } = formatRouteError(e, Boolean(params.rpcAnswerOnFailure), rawAnswers);
    if (rawAnswers) return sendProblem(res, body as Problem);
    return res.status(status).json(body);
  }
}
