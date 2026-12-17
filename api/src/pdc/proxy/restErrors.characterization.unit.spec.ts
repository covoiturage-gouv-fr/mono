import assert from "node:assert/strict";
import { describe, it } from "node:test";
import process from "node:process";
import bodyParser from "body-parser";
import express, { type Request, type Response } from "express";
import {
  ForbiddenException,
  InvalidParamsException,
  NotFoundException,
  UnauthorizedException,
} from "#/ilos/common/index.ts";

// Valeurs de configuration lues à l'import, jamais utilisées pour se connecter.
process.env.APP_POSTGRES_URL ??= "postgres://";
process.env.APP_REDIS_URL ??= "redis://";
const { answer } = await import("./helpers/registerExpressRoute.ts");
const { dataWrapMiddleware } = await import("./middlewares/dataWrapMiddleware.ts");
const { errorHandlerMiddleware } = await import("./middlewares/errorHandlerMiddleware.ts");
const { HttpTransport } = await import("./HttpTransport.ts");

type Flags = Parameters<typeof answer>[1];
const rest: Flags = { successHttpCode: 200 };
const legacy: Flags = { successHttpCode: 200, rpcAnswerOnSuccess: true, rpcAnswerOnFailure: true };

const errors: Record<string, () => Error> = {
  400: () => new InvalidParamsException("bad"),
  401: () => new UnauthorizedException(),
  403: () => new ForbiddenException(),
  404: () => new NotFoundException(),
  500: () => new Error('relation "x" does not exist'),
};

// Serveur réel : corps et statut tels que le client les reçoit, avec les middlewares globaux de la voie REST.
async function fetchApp(setup: (app: express.Express) => void) {
  const app = express();
  app.use(bodyParser.json());
  app.use(dataWrapMiddleware);
  setup(app);
  app.use(errorHandlerMiddleware);
  const server = app.listen(0);
  await new Promise((resolve) => server.once("listening", resolve));
  const { port } = server.address() as { port: number };
  try {
    const res = await fetch(`http://127.0.0.1:${port}/`);
    return { status: res.status, type: res.headers.get("content-type"), text: await res.text() };
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
}

// Même gabarit que `HttpTransport.send` : réponse JSON-RPC portée par le kernel (/honor/stats).
function sent(response: unknown) {
  const out: { status?: number; body?: unknown } = {};
  const res = {
    status(code: number) {
      out.status = code;
      return this;
    },
    json(body: unknown) {
      out.body = body;
      return this;
    },
  };
  // deno-lint-ignore no-explicit-any
  (Object.create(HttpTransport.prototype) as any).send(res, response);
  return out;
}

describe("réponses d'erreur REST (caractérisation)", () => {
  describe("middleware d'erreur Express (authGuard, corps invalide, handlers)", () => {
    const expected: Record<string, [number, string]> = {
      400: [400, '{"id":1,"jsonrpc":"2.0","error":{"code":400,"data":"Error","message":"Invalid params"}}'],
      401: [401, '{"id":1,"jsonrpc":"2.0","error":{"code":401,"data":"Error","message":"Unauthorized Error"}}'],
      403: [403, '{"id":1,"jsonrpc":"2.0","error":{"code":403,"data":"Error","message":"Forbidden Error"}}'],
      404: [404, '{"id":1,"jsonrpc":"2.0","error":{"code":404,"data":"Error","message":"Not found"}}'],
      500: [500, '{"id":1,"jsonrpc":"2.0","error":{"code":500,"data":"Error","message":"Internal Server Error"}}'],
    };
    for (const [code, make] of Object.entries(errors)) {
      it(`${code}`, async () => {
        const r = await fetchApp((app) => app.get("/", (_req: Request, _res: Response, next) => next(make())));
        assert.deepStrictEqual([r.status, r.text], expected[code]);
      });
    }
  });

  describe("route REST /v3.4 (enveloppe JSON-RPC)", () => {
    const expected: Record<string, [number, string]> = {
      400: [400, '{"jsonrpc":"2.0","id":1,"error":{"data":"bad","code":-32602,"message":"Invalid params"}}'],
      401: [401, '{"jsonrpc":"2.0","id":1,"error":{"code":-32501,"message":"Unauthorized Error"}}'],
      403: [403, '{"jsonrpc":"2.0","id":1,"error":{"code":-32503,"message":"Forbidden Error"}}'],
      404: [404, '{"jsonrpc":"2.0","id":1,"error":{"code":-32504,"message":"Not found"}}'],
      500: [500, '{"jsonrpc":"2.0","id":1,"error":{"code":500,"data":"Error","message":"Internal Server Error"}}'],
    };
    for (const [code, make] of Object.entries(errors)) {
      it(`${code}`, async () => {
        const r = await fetchApp((app) =>
          app.get("/", (_req: Request, res: Response) => answer(res, legacy, () => Promise.reject(make()), false))
        );
        assert.deepStrictEqual([r.status, r.text], expected[code]);
      });
    }
  });

  describe("route REST /v3.6 (problem+json)", () => {
    const expected: Record<string, [number, string]> = {
      400: [
        400,
        '{"type":"https://tech.covoiturage.beta.gouv.fr/problems/validation-error","title":"Erreur de validation","status":400,"detail":"bad"}',
      ],
      401: [
        401,
        '{"type":"https://tech.covoiturage.beta.gouv.fr/problems/unauthorized","title":"Authentification requise","status":401,"detail":"Authentification requise ou invalide."}',
      ],
      403: [
        403,
        '{"type":"https://tech.covoiturage.beta.gouv.fr/problems/forbidden","title":"Accès refusé","status":403,"detail":"Vous n\'avez pas les droits pour cette ressource."}',
      ],
      404: [
        404,
        '{"type":"https://tech.covoiturage.beta.gouv.fr/problems/not-found","title":"Ressource introuvable","status":404,"detail":"La ressource demandée n\'existe pas."}',
      ],
      500: [
        500,
        '{"type":"about:blank","title":"Internal Server Error","status":500,"detail":"Une erreur interne est survenue."}',
      ],
    };
    for (const [code, make] of Object.entries(errors)) {
      it(`${code}`, async () => {
        const r = await fetchApp((app) =>
          app.get("/", (_req: Request, res: Response) => answer(res, rest, () => Promise.reject(make()), true))
        );
        assert.deepStrictEqual([r.status, r.text], expected[code]);
      });
    }
  });

  describe("route REST sans enveloppe (/v3.4 sans drapeaux)", () => {
    const expected: Record<string, [number, string]> = {
      400: [400, '"bad"'],
      401: [401, '{"error":"Unauthorized Error"}'],
      403: [403, '{"error":"Forbidden Error"}'],
      404: [404, '{"error":"Not found"}'],
      500: [500, '{"error":"Internal Server Error"}'],
    };
    for (const [code, make] of Object.entries(errors)) {
      it(`${code}`, async () => {
        const r = await fetchApp((app) =>
          app.get("/", (_req: Request, res: Response) => answer(res, rest, () => Promise.reject(make()), false))
        );
        assert.deepStrictEqual([r.status, r.text], expected[code]);
      });
    }
  });

  describe("HttpTransport.send (/honor/stats, réponse du kernel)", () => {
    const rpc = (code: number, data: unknown) => ({ id: 1, jsonrpc: "2.0", error: { code, data, message: "m" } });
    it("succès", () => {
      assert.deepStrictEqual(sent({ id: 1, jsonrpc: "2.0", result: { a: 1 } }), {
        status: 200,
        body: { id: 1, jsonrpc: "2.0", result: { a: 1 } },
      });
    });
    it("400 : données de validation analysées", () => {
      const data = JSON.stringify([{ message: "must be string", data: "secret" }]);
      assert.deepStrictEqual(sent(rpc(-32602, data)), {
        status: 400,
        body: rpc(-32602, [{ message: "must be string" }]),
      });
    });
    it("403", () => {
      assert.deepStrictEqual(sent(rpc(-32503, "Forbidden")), { status: 403, body: rpc(-32503, "Forbidden") });
    });
    it("404", () => {
      assert.deepStrictEqual(sent(rpc(-32504, "Not found")), { status: 404, body: rpc(-32504, "Not found") });
    });
    it("500 : message interne masqué", () => {
      assert.deepStrictEqual(sent(rpc(-32603, 'relation "x" does not exist')), {
        status: 500,
        body: { id: 1, jsonrpc: "2.0", error: { code: -32603, data: "Error", message: "Internal Server Error" } },
      });
    });
  });
});
