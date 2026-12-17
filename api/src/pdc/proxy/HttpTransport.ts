import { problem, sendProblem, wantsProblem } from "./helpers/problemDetails.ts";
import bodyParser from "body-parser";
import cors from "cors";
import express, { type NextFunction, type Request, type Response } from "express";
import helmet from "helmet";
import type { QueryConfig } from "pg";
import type { Server } from "node:http";
import { Redis } from "ioredis";
import {
  children,
  type ConfigInterface,
  ConfigInterfaceResolver,
  type HandlerConfigType,
  InvalidRequestException,
  type KernelInterface,
  proxy,
  type RegisterHookInterface,
  router,
  type RPCResponseType,
  type RPCSingleCallType,
  type TransportInterface,
  UnauthorizedException,
} from "#/ilos/common/index.ts";
import { handlerListIdentifier, ServiceProvider } from "#/ilos/core/index.ts";
import { LegacyPostgresConnection } from "#/ilos/connection-postgres/index.ts";
import { registerOnSignal } from "#/lib/process/index.ts";

import { env_or_fail, env_or_false } from "#/lib/env/index.ts";
import { taggedLogger } from "#/lib/logger/tagged.ts";
import { auditLog } from "#/pdc/proxy/audit.ts";
import { get } from "#/lib/object/index.ts";
import { join } from "#/lib/path/index.ts";
import { isRpcEndpointEnabled } from "./helpers/rpcEndpointEnabled.ts";
import { Sentry, SentryProvider, setupExpressErrorHandler } from "#/pdc/providers/sentry/index.ts";
import { shouldHandleError } from "#/pdc/providers/sentry/scrub.ts";
import { registerExpressRoute } from "#/pdc/proxy/helpers/registerExpressRoute.ts";
import { asyncHandler } from "./helpers/asyncHandler.ts";
import { createRPCPayload } from "./helpers/createRPCPayload.ts";
import { problemDocHandler } from "./helpers/problemDocHandler.ts";
import { versions } from "./config/API_VERSION.ts";
import { startHealthServer } from "./helpers/healthServer.ts";
import { injectContext } from "./helpers/injectContext.ts";
import { mapStatusCode } from "./helpers/mapStatusCode.ts";
import { accessLogMiddleware } from "./middlewares/accessLogMiddleware.ts";
import { type CacheMiddleware, cacheMiddleware } from "./middlewares/cacheMiddleware.ts";
import { dataWrapMiddleware, errorHandlerMiddleware } from "./middlewares/index.ts";
import { notFoundMiddleware } from "./middlewares/notFoundMiddleware.ts";
import {
  apiRateLimiter,
  authRateLimiter,
  monHonorCertificateRateLimiter,
  rateLimiter,
} from "./middlewares/rateLimiter.ts";
import { sessionMiddleware } from "./middlewares/sessionMiddleware.ts";

// Plafond d'un batch JSON-RPC : le limiteur de débit compte la requête HTTP, pas les appels.
const MAX_RPC_BATCH_SIZE = 20;
const log = taggedLogger("[http]");

export class HttpTransport implements TransportInterface {
  private kernel: KernelInterface;
  app!: express.Express;
  config!: ConfigInterface;
  port!: string;
  server!: Server;
  healthServer: Server | undefined;
  cache!: CacheMiddleware;

  constructor(kernel: KernelInterface) {
    this.kernel = kernel;
  }

  getKernel(): KernelInterface {
    return this.kernel;
  }

  getInstance(): Server {
    return this.server;
  }

  async up(opts: string[] = []): Promise<void> {
    this.getProviders();

    const optsPort = parseInt(opts[0], 10);
    const port = optsPort || optsPort === 0 ? optsPort : this.config.get("proxy.port", 8080);

    this.app = express();
    this.setup();

    this.start(port);
    await this.startHealth(this.config.get("proxy.healthPort", 8081));
  }

  async down(): Promise<void> {
    if (this.server) {
      this.server.close();
    }
    if (this.healthServer) {
      this.healthServer.close();
      // close() attend la fin des connexions keep-alive.
      this.healthServer.closeAllConnections();
    }
  }

  private async startHealth(port: number): Promise<void> {
    let shuttingDown = false;
    registerOnSignal("SIGTERM", () => {
      shuttingDown = true;
    });
    const pg = this.kernel.getContainer().get(LegacyPostgresConnection);
    this.healthServer = await startHealthServer(port, {
      // query_timeout est lu par pg à l'exécution mais absent de QueryConfig
      checkReady: () => pg.getClient().query({ text: "SELECT 1", query_timeout: 500 } as QueryConfig),
      isShuttingDown: () => shuttingDown,
    });
  }

  setup(): void {
    this.registerBeforeAllHandlers();
    this.registerAccessLog();
    this.registerBodyHandler();
    this.registerSessionHandler();
    this.registerSecurity();
    this.registerGlobalMiddlewares();
    this.registerCache();
    this.registerProblemRoutes();
    this.registerNestedRoutes();
    this.registerHonorRoutes();
    this.registerCallHandler();
    this.registerAfterAllHandlers();
    this.registerStaticFolder();
    this.app.use(notFoundMiddleware);
  }

  getApp(): express.Express {
    return this.app;
  }

  // Les types d'erreur v3.5+ se résolvent ici ; route publique, limiteur dédié comme les autres routes publiques.
  private registerProblemRoutes(): void {
    this.app.get("/:api_version/problems/:slug", rateLimiter({}, "rl-problems"), problemDocHandler(versions));
  }

  private registerNestedRoutes() {
    this.kernel.getContainer().bind(proxy).toConstantValue(this.app);
    const serviceProviders = this.kernel.getContainer().getAll<ServiceProvider>(children);
    for (const serviceProvider of serviceProviders) {
      const container = serviceProvider.getContainer();
      if (container.isBound(router)) {
        const routerInstance = container.resolve<RegisterHookInterface>(container.get(router));
        routerInstance.register();
      }
    }
    const handlers = this.kernel.getContainer().getAll<HandlerConfigType>(handlerListIdentifier);
    for (const handler of handlers) {
      if (handler.apiRoute) {
        const config = {
          ...handler.apiRoute,
          action: `${handler.service}:${handler.method}`,
        };
        registerExpressRoute(this.app, this.kernel, config);
      }
    }
  }

  private async getProviders(): Promise<void> {
    this.config = this.kernel.getContainer().get(ConfigInterfaceResolver);
  }

  private registerBeforeAllHandlers(): void {
    this.kernel.getContainer().get(SentryProvider);
    Sentry.setTag("transport", "node:http");
    Sentry.setTag("version", this.config.get("sentry.version"));
  }

  // En premier : couvre aussi les requêtes rejetées avant routage (corps invalide, maintenance, 404).
  private registerAccessLog(): void {
    this.app.use(accessLogMiddleware());
  }

  private registerBodyHandler(): void {
    this.app.use(bodyParser.json({ limit: "2mb" }));
    this.app.use(bodyParser.urlencoded({ extended: false }));
    // body-parser 2 laisse req.body à undefined sans corps ; les handlers attendent un objet
    this.app.use((req: Request, _res: Response, next: NextFunction) => {
      req.body ??= {};
      next();
    });
  }

  private registerSessionHandler(): void {
    // needed for reverse-proxy compatibility
    // must be set before configuring the session
    this.app.set("trust proxy", 1);

    // Initiate the session from the cookie
    this.app.use(sessionMiddleware(this.kernel));
  }

  private registerSecurity(): void {
    // protect with typical headers and enable cors
    this.app.use(helmet());

    // Politique générale, sauf /honor qui a la sienne (plus bas).
    // L'exclusion est testée explicitement : le montage par expression régulière d'Express
    // ne se comporte pas comme un préfixe, et l'ancien motif n'excluait rien.
    const generalCors = cors({
      origin: this.config.get("proxy.cors"),
      optionsSuccessStatus: 200,
      // Allow-Access-Credentials lets XHR requests send Cookies to a different URL
      credentials: true,
    });
    this.app.use((req: Request, res: Response, next: NextFunction) => {
      if (/^\/honor\b/.test(req.path)) return next();
      return generalCors(req, res, next);
    });

    // apply specific cors policy
    this.app.use(
      "/honor",
      cors({
        origin: this.config.get("proxy.certUrl"),
        optionsSuccessStatus: 200,
      }),
    );
  }

  private registerGlobalMiddlewares(): void {
    // Réponses authentifiées : jamais de cache partagé ni d'historique navigateur.
    this.app.use((_req: Request, res: Response, next: NextFunction) => {
      res.set("Cache-Control", "no-store");
      next();
    });

    // maintenance mode
    this.app.use((req: Request, res: Response, next: NextFunction) => {
      if (env_or_false("APP_MAINTENANCE")) {
        if (wantsProblem(req)) return sendProblem(res, problem("service-unavailable"));
        res.status(503).json({ code: 503, error: "Service Unavailable" });
        return;
      }

      next();
    });

    this.app.use(dataWrapMiddleware);
  }

  private registerCache(): void {
    // create Redis connection only when the cache is enabled
    const enabled = this.config.get("cache.enabled");
    const gzipped = this.config.get("cache.gzipped");
    const authToken = this.config.get("cache.authToken");
    const driver = enabled ? new Redis(this.config.get("connections.redis")) : null;
    this.cache = cacheMiddleware({ enabled, driver, gzipped, authToken });

    this.app.delete(
      "/cache",
      authRateLimiter(),
      this.cache.auth(),
      asyncHandler(async (req: Request, res: Response) => {
        const prefix = (req.query.prefix as string | undefined) || "*";
        const result = await this.cache.flush(prefix);
        auditLog.info("cache:flush", { outcome: "ok", transport: "http", prefix });
        res.status(200).json({ id: 1, jsonrpc: "2.0", result });
      }),
    );
  }

  private registerAfterAllHandlers(): void {
    // add the RPC method as tag
    this.app.use(
      (error: Error, req: Request, _res: Response, next: NextFunction) => {
        const body = Array.isArray(req.body) ? req.body[0] : req.body;
        if (body) Sentry.setTag("method", get(body, "method", "not set"));

        next(error);
      },
    );

    setupExpressErrorHandler(this.app, { shouldHandleError });

    // general error handler
    // keep last
    this.app.use(errorHandlerMiddleware);
  }

  private registerHonorRoutes() {
    /**
     * Save a hit to the generated certificate (public or private sector)
     * 201 Response has a 'Location' header redirecting to the public stats page.
     * https://tools.ietf.org/html/rfc7231#section-6.3.2
     *
     * Rate limiter is pretty low as few certificates should be generated by IP per minute.
     * CORS policy is specific to this route
     */
    this.app.post(
      "/honor",
      monHonorCertificateRateLimiter(),
      asyncHandler(async (req: Request, res: Response, _next: NextFunction) => {
        await this.kernel.handle(
          createRPCPayload(
            "honor:save",
            { type: req.body.type, employer: req.body.employer },
            { permissions: ["common.honor.save"] },
          ),
        );
        res.status(201).header(
          "Location",
          `${env_or_fail("APP_APP_URL")}/honor/stats`,
        ).json({ saved: true });
      }),
    );

    /**
     * Expose stats publicly
     */
    this.app.get(
      "/honor/stats",
      rateLimiter(),
      asyncHandler(
        async (_req: Request, res: Response, _next: NextFunction) => {
          const response = await this.kernel.handle(
            createRPCPayload("honor:stats", {}, {
              permissions: ["common.honor.stats"],
            }),
          );
          this.send(res, response as RPCResponseType);
        },
      ),
    );
  }

  /**
   * Serve static files
   * Files must be copied to dist/public folder
   */
  private registerStaticFolder() {
    const __dirname = new URL(".", import.meta.url).pathname;
    log.debug("static folder", { path: join(__dirname, "public/.well-known") });
    this.app.use(
      "/.well-known",
      express.static(join(__dirname, "public/.well-known")),
    );
  }

  /**
   * Calls to the /rpc endpoint
   */
  private registerCallHandler(): void {
    const endpoint = this.config.get("proxy.rpc.endpoint");

    // Canal fermé hors local/CI : aucun client ne l'utilise, cf. rpcEndpointEnabled.ts.
    const envs = [env_or_fail("NODE_ENV", "local"), env_or_fail("APP_ENV", "local")];
    if (!isRpcEndpointEnabled(envs, env_or_false("APP_ENABLE_RPC_ENDPOINT"))) {
      log.info("rpc disabled", { endpoint });
      return;
    }

    /**
     * List all RPC actions
     * - disabled when deployed
     */
    if (env_or_fail("APP_ENV", "local") === "local") {
      this.app.get(
        endpoint,
        rateLimiter(),
        asyncHandler(
          async (_req: Request, res: Response, _next: NextFunction) => {
            const response = this.kernel
              .getContainer()
              .getHandlers()
              .map((def) => ({
                service: def.service,
                method: def.method,
              }))
              .reduce((acc: string[], { service, method }) => {
                acc.push(`${service}:${method}`);
                return acc;
              }, []);
            res.json(response);
          },
        ),
      );
    }

    // register the POST route to /rpc
    this.app.post(
      endpoint,
      apiRateLimiter(),
      asyncHandler(
        async (
          req: Request,
          res: Response,
          _next: NextFunction,
        ): Promise<void> => {
          // if (req.originalUrl === "/rpc?methods=trip:stats") {
          //   res.setTimeout(120000);
          // }
          // inject the req.session.user to context in the body
          const isBatch = Array.isArray(req.body);

          // Un batch compte pour une requête au limiteur de débit : sans plafond, un seul appel
          // multiplie n'importe quelle action par plusieurs milliers.
          if (isBatch && req.body.length > MAX_RPC_BATCH_SIZE) {
            throw new InvalidRequestException(
              `Batch size exceeds ${MAX_RPC_BATCH_SIZE} calls`,
            );
          }

          const user = get(req, "session.user", null);

          if (!user) {
            throw new UnauthorizedException();
          }

          // nest the params and _context and inject the session user
          // from { id: 1, jsonrpc: '2.0', method: 'a:b' params: {} }
          // to { id: 1, jsonrpc: '2.0', method: 'a:b' params: { params: {}, _context: {} } }
          req.body = isBatch
            ? req.body.map((doc: RPCSingleCallType) => injectContext(doc, user))
            : injectContext(req.body, user);

          // pass the request to the kernel
          const response = (await this.kernel.handle(req.body)) as RPCResponseType;

          // send the response
          this.send(res, response);
        },
      ),
    );
  }

  private start(port = 8080, _timeout = 30000): void {
    this.server = this.app.listen(
      port,
      () => log.info("listening", { port, version: this.config.get("sentry.version") }),
    );
    // FIXME
    // this.server.setTimeout(_timeout);
  }

  /**
   * Send the response to the client
   * - set optional headers
   * - set the status code (converted from an RPC status code)
   * - set the body. Error patterns are parsed
   */
  public send(
    res: Response,
    response: RPCResponseType,
    headers: { [key: string]: string } = {},
    unnestResult = false,
  ): void {
    if ("success" in (response as object)) {
      this.setHeaders(res, headers);
    }

    // get the HTTP status code from response meta or convert RPC code
    const status = get(
      response,
      "result.meta.httpStatus",
      mapStatusCode(response),
    ) as number;

    // La voie REST masque déjà les 5xx ; sans cela le canal RPC rend le message Postgres brut.
    res.status(status).json(this.maskInternalError(this.parseErrorData(response, unnestResult), status));
  }

  /**
   * Remplace les détails d'une erreur interne par un libellé générique.
   *
   * `Kernel` sérialise `e.message` dans `error.data` : sur le canal RPC, une requête SQL en
   * échec rendait le message Postgres (colonnes, types, tables) à l'appelant.
   */
  private maskInternalError(response: RPCResponseType, status: number): RPCResponseType {
    // Lot : chaque réponse porte son propre code, le statut HTTP global ne dit rien des erreurs internes.
    if (Array.isArray(response)) {
      return response.map((item) =>
        this.maskInternalError(item as RPCResponseType, mapStatusCode(item as RPCResponseType))
      ) as unknown as RPCResponseType;
    }
    if (status < 500) return response;
    const error = (response as { error?: { data?: unknown; message?: string } })?.error;
    if (!error) return response;

    return {
      ...(response as object),
      error: { ...error, data: "Error", message: "Internal Server Error" },
    } as RPCResponseType;
  }

  /**
   * add non-null headers on successful responses
   */
  private setHeaders(
    res: Response,
    headers: { [key: string]: string } = {},
  ): void {
    Object.keys(headers).forEach((k: string) => {
      if (typeof headers[k] === "string") {
        res.set(k, headers[k]);
      }
    });
  }

  /**
   * Parse JSON payloads passed to the error.data object
   * clean up data key to avoid leaks and reduce size
   */
  private parseErrorData(
    rpcResponse: RPCResponseType,
    unnestResult = false,
  ): RPCResponseType {
    const response = rpcResponse as { result?: RPCResponseType; error?: { data?: unknown } };
    if (!("error" in response) || !("data" in response.error!)) {
      return unnestResult ? response.result : rpcResponse;
    }
    if (typeof response.error!.data !== "string") return rpcResponse;

    try {
      const parsed = JSON.parse(response.error!.data);
      const cleaned = (Array.isArray(parsed) ? parsed : [parsed]).map((d) => {
        delete d.data;
        return d;
      });

      response.error!.data = cleaned;
    } catch {
      // data non JSON : laissée telle quelle
    }

    return rpcResponse;
  }
}
