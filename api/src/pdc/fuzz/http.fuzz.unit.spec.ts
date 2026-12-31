import "./env.ts";
import assert from "node:assert/strict";
import { request } from "node:http";
import type { AddressInfo } from "node:net";
import { after, before, describe, it } from "node:test";
import express, { type NextFunction, type Request, type RequestHandler, type Response } from "express";
import type { ContextType, KernelInterface, ParamsType, RouteParams } from "#/ilos/common/index.ts";
import {
  fromSchema,
  fuzzRuns,
  fuzzSeed,
  leaksInternals,
  mutate,
  nastyValue,
  prototypeSnapshot,
  randomString,
  Rng,
} from "#/lib/test/fuzz.ts";
import { ValidatorMiddleware as StructValidatorMiddleware } from "#/pdc/providers/superstruct/ValidatorMiddleware.ts";
import { HttpTransport } from "#/pdc/proxy/HttpTransport.ts";
import { routeHandler } from "#/pdc/proxy/helpers/registerExpressRoute.ts";
import { errorHandlerMiddleware } from "#/pdc/proxy/middlewares/errorHandlerMiddleware.ts";
import { notFoundMiddleware } from "#/pdc/proxy/middlewares/notFoundMiddleware.ts";
import { CreateJourneyAction } from "#/pdc/services/acquisition/actions/CreateJourneyAction.ts";
import { PatchJourneyAction } from "#/pdc/services/acquisition/actions/PatchJourneyAction.ts";
import { UpdateUserAction } from "#/pdc/services/dashboard/actions/users/UpdateUserAction.ts";
import { MANAGE_SCOPES_PERMISSION } from "#/pdc/services/dashboard/middlewares/UserScopeGuardMiddleware.ts";
import { PersonalDataProvider } from "#/pdc/providers/personal-data/PersonalDataProvider.ts";
import { UsersRepository } from "#/pdc/services/dashboard/providers/UsersRepository.ts";
import { isAtLeastV3_5 } from "#/pdc/services/acquisition/contracts/apiVersion.ts";
import { bootValidator, discoverInputs, macro, schemaOf } from "./inputs.ts";

const RUNS = fuzzRuns(1_000);
// Garde-fou contre un blocage, pas une mesure fine : la machine de CI peut être chargée.
const MAX_MS = 5_000;

const inputs = await discoverInputs();
const validator = await bootValidator(inputs.bindings);
const structMiddleware = new StructValidatorMiddleware();
const prototypes = prototypeSnapshot();

// Services stub : l'action réelle s'exécute jusqu'à la base, remplacée par une réponse neutre.
const acquisition = {
  registerRequest: () => Promise.resolve({ created_at: new Date(), terms_violation_error_labels: [] }),
  patchCarpool: () => Promise.resolve(),
};
const createAction = new CreateJourneyAction(validator, acquisition as never);
const patchAction = new PatchJourneyAction(acquisition as never);
const emptyClient = { query: () => Promise.resolve({ rows: [] }), release: () => {} };
const emptyDb = { getClient: () => ({ ...emptyClient, connect: () => Promise.resolve(emptyClient) }) };
const updateUserAction = new UpdateUserAction(
  new UsersRepository(emptyDb as never, {} as never, new PersonalDataProvider()),
  { destroyByUser: async () => undefined } as never,
  {} as never,
);

type Route = { action: string; apiRoute: RouteParams; validate: (p: ParamsType, ctx: ContextType) => Promise<unknown> };

function routes(): Route[] {
  const out = new Map<string, Route>();
  for (const t of inputs.ajv) {
    if (!t.apiRoute || out.has(t.action)) continue;
    const versioned = inputs.ajv.find((o) => o.action === t.action && o.version === "v3_5");
    out.set(t.action, {
      action: t.action,
      apiRoute: t.apiRoute,
      validate: async (p, ctx) => {
        const v35 = versioned && isAtLeastV3_5(ctx.call?.api_version_range);
        await validator.validate(p, v35 ? versioned.alias : t.alias);
        if (t.action === "acquisition:patch") await patchAction.call({ method: t.action, params: p, context: ctx });
      },
    });
  }
  for (const t of inputs.structs) {
    if (!t.apiRoute || out.has(t.action)) continue;
    out.set(t.action, {
      action: t.action,
      apiRoute: t.apiRoute,
      validate: (p, ctx) => structMiddleware.process(p, ctx, (d) => Promise.resolve(d), t.struct),
    });
  }
  // Action réelle sur une base vide : la modification d'un compte inconnu doit répondre 404.
  const update = out.get("dashboard:updateUser")!;
  out.set("dashboard:updateUser", {
    ...update,
    validate: async (p, ctx) => {
      const data = await update.validate(p, ctx);
      const admin = {
        ...ctx,
        call: { ...ctx.call, user: { role: "registry.admin", permissions: [MANAGE_SCOPES_PERMISSION] } },
      };
      return updateUserAction.handle(data as never, admin);
    },
  });
  const create = CreateJourneyAction.ilos.apiRoute as RouteParams;
  out.set("acquisition:create", {
    action: "acquisition:create",
    apiRoute: create,
    validate: (p, ctx) => createAction.call({ method: "acquisition:create", params: p, context: ctx }),
  });
  return [...out.values()];
}

const ROUTES = routes();

const kernel = {
  call: async (action: string, params: ParamsType, ctx: ContextType) => {
    const route = ROUTES.find((r) => r.action === action)!;
    const user = { operator_id: 1, territory_id: 1, permissions: ["*"] };
    await route.validate(params, { ...ctx, call: { ...ctx.call, user } });
    return { ok: true };
  },
} as unknown as KernelInterface;

// Chaîne HTTP de production (journal, corps, en-têtes de sécurité, CORS, enveloppes) sans Redis ni PostgreSQL.
function buildApp(): express.Express {
  const transport = new HttpTransport(kernel);
  const config: Record<string, unknown> = {
    "proxy.cors": ["https://app.example.test"],
    "proxy.session.name": "sid",
    "proxy.certUrl": "https://cert.example.test",
  };
  transport.config = { get: (k: string, fallback?: unknown) => config[k] ?? fallback } as never;
  transport.app = express();
  for (const step of ["registerAccessLog", "registerBodyHandler", "registerSecurity", "registerGlobalMiddlewares"]) {
    (transport as unknown as Record<string, () => void>)[step]();
  }
  const app = transport.app;
  const asOperator: RequestHandler = (req: Request, _res: Response, next: NextFunction) => {
    req.stateless = { user: { operator_id: 1, role: "operator.admin", permissions: ["*"] } };
    next();
  };
  for (const r of ROUTES) {
    const path = `/:api_version/${r.apiRoute.path}`.replaceAll("//", "/");
    const method = r.apiRoute.method.toLowerCase() as "get" | "post";
    app[method](path, asOperator, routeHandler(kernel, { ...r.apiRoute, action: r.action }));
  }
  app.use(notFoundMiddleware);
  app.use(errorHandlerMiddleware);
  return app;
}

type Req = { method: string; path: string; headers: Record<string, string>; body?: string | Buffer };
type Res = { status: number; text: string; ms: number };

function send(port: number, r: Req): Promise<Res> {
  const start = performance.now();
  return new Promise((resolve, reject) => {
    // Connexion neuve : sous Deno, un corps non lu bloque la connexion réutilisée jusqu'à son expiration.
    const options = { host: "127.0.0.1", port, agent: false, method: r.method, path: r.path, headers: r.headers };
    const req = request(options, (res) => {
      const chunks: Buffer[] = [];
      res.on("data", (c) => chunks.push(c));
      res.on(
        "end",
        () =>
          resolve({
            status: res.statusCode ?? 0,
            text: Buffer.concat(chunks).toString(),
            ms: performance.now() - start,
          }),
      );
    });
    // Corps refusé avant lecture (413) : le serveur peut couper la connexion après avoir répondu.
    req.on("response", () => req.on("error", () => {}));
    req.on("error", reject);
    if (r.body !== undefined) req.end(r.body);
    else req.end();
  });
}

const VERSIONS = ["v3", "v3.1", "v3.4", "v3.5", "v3.6", "v2", "v99", "vX", "v3.5.0-rc.1", "%ff", "v3%00", "~v3", ""];

function pathFor(rng: Rng, r: Route): string {
  const version = rng.bool(0.8) ? rng.pick(["v3", "v3.4", "v3.5", "v3.6"]) : rng.pick(VERSIONS);
  const param = rng.pick([
    "abc",
    "8d4ba1fd-2f4a-4a3e-9d6f-0a8a9a6c2f11",
    "%",
    "%ff",
    "..%2f..",
    "a%00b",
    "-1",
    "x".repeat(300),
    "%E2%80%AE",
  ]);
  return `/${version}/${r.apiRoute.path.replace(/^\//, "").replace(/:[a-z_]+/g, param)}`;
}

function queryFor(rng: Rng): string {
  if (rng.bool(0.4)) return "";
  const pairs = [
    "status=ok",
    `limit=${rng.pick(["10", "1e3", "-1", "NaN", "10abc", "999999999999", "", "0x10"])}`,
    `offset=${rng.pick(["0", "10001", "1.5", "Infinity"])}`,
    `start=${rng.pick(["2024-06-01T00:00:00Z", "2024-02-30", "%00", "2024-03-31T02:30:00%2B01:00"])}`,
    "a[__proto__][polluted]=1",
    "__proto__[polluted]=1",
    "constructor[prototype][polluted]=1",
    "limit[]=1&limit[]=2",
    "status[$ne]=x",
    `x=${encodeURIComponent(randomString(rng, 20).toWellFormed())}`,
    "%",
    "a=%ZZ",
  ];
  return "?" + Array.from({ length: rng.int(1, 4) }, () => rng.pick(pairs)).join("&");
}

// Construit en chaîne : JSON.stringify est récursif et sa limite de pile varie d'un passage à l'autre.
function deepJson(depth: number, kind: "array" | "object"): string {
  return kind === "array"
    ? "[".repeat(depth) + "1" + "]".repeat(depth)
    : '{"a":'.repeat(depth) + "1" + "}".repeat(depth);
}

function bodyFor(rng: Rng, r: Route): { body?: string | Buffer; type?: string; extra?: Record<string, string> } {
  const schema = inputs.ajv.find((t) => t.action === r.action)?.alias;
  const base = schema ? fromSchema(rng, schemaOf(inputs.bindings, schema), macro) : {};
  switch (rng.int(0, 11)) {
    case 0:
      return { body: "{", type: "application/json" };
    case 1:
      return {
        body: '{"__proto__":{"polluted":1},"constructor":{"prototype":{"polluted":1}}}',
        type: "application/json",
      };
    case 2:
      return {
        body: deepJson(rng.pick([1_000, 50_000]), rng.bool() ? "array" : "object"),
        type: "application/json",
      };
    case 3:
      return { body: `{"a":"${"x".repeat(rng.pick([100_000, 2 * 1024 * 1024 - 100]))}"}`, type: "application/json" };
    case 4:
      return { body: "a[__proto__][polluted]=1&b=%ZZ", type: "application/x-www-form-urlencoded" };
    case 5:
      return {
        body: Buffer.from([0xff, 0xfe, 0x00, 0x7b]),
        type: rng.pick(["application/json", "application/json; charset=utf-16", "application/json; charset=x-unknown"]),
      };
    case 6:
      return {
        body: "not gzip",
        type: "application/json",
        extra: { "Content-Encoding": rng.pick(["gzip", "br", "deflate", "x-foo"]) },
      };
    case 7:
      return { body: JSON.stringify(nastyValue(rng)), type: "application/json" };
    case 8:
      return {
        body: JSON.stringify(base),
        type: rng.pick(["text/plain", "application/json", "application/vnd.api+json"]),
      };
    default:
      return { body: JSON.stringify(rng.bool(0.15) ? base : mutate(rng, base)) ?? "null", type: "application/json" };
  }
}

describe("fuzz de la chaîne HTTP en mémoire", () => {
  const app = buildApp();
  const server = app.listen(0);
  let port = 0;
  before(async () => {
    await new Promise((resolve) => server.once("listening", resolve));
    port = (server.address() as AddressInfo).port;
  });
  after(() => new Promise((resolve) => server.close(resolve)));

  it("corps au-delà de 2 Mo : 413", async () => {
    const res = await fetch(`http://127.0.0.1:${port}/v3.5/journeys`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: `{"a":"${"x".repeat(2 * 1024 * 1024 + 10)}"}`,
    }).catch((e) => e as Error);
    assert(!(res instanceof Error), String(res));
    assert.strictEqual(res.status, 413);
    assert(!leaksInternals(await res.text()));
  });

  const regressions: [string, string, unknown, number][] = [
    ["POST", "/v3/auth/credentials", { operator_id: "x" }, 400],
    ["DELETE", "/v3/dashboard/operator/abc", undefined, 400],
    ["PUT", "/v3/dashboard/user", {
      id: 424242,
      firstname: "A",
      lastname: "B",
      email: "a@example.com",
      role: "territory.user",
    }, 404],
  ];
  for (const [method, path, body, expected] of regressions) {
    it(`${method} ${path} : ${expected}`, async () => {
      const res = await fetch(`http://127.0.0.1:${port}${path}`, {
        method,
        headers: { "Content-Type": "application/json" },
        body: body === undefined ? undefined : JSON.stringify(body),
      });
      assert.strictEqual(res.status, expected, await res.text());
    });
  }

  it("JSON très profond : jamais de 5xx", async () => {
    for (const r of ROUTES.filter((r) => r.apiRoute.method !== "GET")) {
      for (const body of [deepJson(100_000, "array"), deepJson(100_000, "object")]) {
        for (const version of ["v3.5"]) {
          const path = `/${version}/${r.apiRoute.path.replace(/^\//, "").replace(/:[a-z_]+/g, "1")}`;
          const res = await fetch(`http://127.0.0.1:${port}${path}`, {
            method: r.apiRoute.method,
            headers: { "Content-Type": "application/json" },
            body: r.apiRoute.method === "GET" ? undefined : body,
          });
          const text = await res.text();
          assert(
            res.status < 500,
            `${res.status} ${text.slice(0, 200)} ← ${r.apiRoute.method} ${path} ${body.slice(0, 8)} (${body.length})`,
          );
        }
      }
    }
  });

  it("cookie de session : corps non JSON → 415, Origin non autorisée → 403", async () => {
    const url = `http://127.0.0.1:${port}/v3/journeys`;
    const cookie = { Cookie: "sid=s%3Aabc.def" };
    const text = await fetch(url, { method: "POST", headers: { ...cookie, "Content-Type": "text/plain" }, body: "x" });
    assert.strictEqual(text.status, 415);
    const origin = await fetch(url, {
      method: "POST",
      headers: { ...cookie, "Content-Type": "application/json", Origin: "https://evil.example" },
      body: "{}",
    });
    assert.strictEqual(origin.status, 403);
  });

  it("monte les routes validées", () => assert(ROUTES.length >= 20, `${ROUTES.length} routes`));

  it("aucune entrée client ne produit de 5xx, de fuite interne ni de pollution", async () => {
    const rng = new Rng(fuzzSeed());
    const statuses = new Map<number, number>();
    for (let i = 0; i < RUNS; i++) {
      const route = rng.pick(ROUTES);
      const { body, type, extra } = route.apiRoute.method === "GET" && rng.bool(0.7) ? {} : bodyFor(rng, route);
      const headers: Record<string, string> = { ...extra };
      if (body !== undefined) headers["Content-Length"] = String(Buffer.byteLength(body));
      if (type) headers["Content-Type"] = type;
      if (rng.bool(0.3)) headers.Accept = "application/problem+json";
      if (rng.bool(0.15)) headers.Cookie = rng.pick(["sid=s%3Aabc.def", "sid=", "other=1; sid=x", "sidx=1"]);
      if (rng.bool(0.1)) headers.Origin = rng.pick(["https://evil.example", "null", "https://app.example.test"]);
      const req: Req = { method: route.apiRoute.method, path: pathFor(rng, route) + queryFor(rng), headers, body };
      const repro = `${req.method} ${req.path.slice(0, 200)} ${type ?? ""} ${JSON.stringify(extra ?? {})} ${
        String(body ?? "").slice(0, 200)
      }`;
      const res = await send(port, req).catch((e: Error) => assert.fail(`${e.message} ← ${repro}`));
      statuses.set(res.status, (statuses.get(res.status) ?? 0) + 1);
      assert(res.status < 500, `${res.status} ${res.text.slice(0, 300)} ← ${repro}`);
      assert(!leaksInternals(res.text), `fuite ${res.text.slice(0, 300)} ← ${repro}`);
      assert(res.ms < MAX_MS, `${Math.round(res.ms)} ms ← ${repro}`);
      assert.deepStrictEqual(prototypeSnapshot(), prototypes, `pollution ← ${repro}`);
      assert.strictEqual(({} as Record<string, unknown>).polluted, undefined, `pollution ← ${repro}`);
    }
    // Le fuzz doit aussi traverser la validation jusqu'au succès, pas seulement des rejets.
    assert(statuses.has(200) || statuses.has(201), JSON.stringify([...statuses]));
  });
});
