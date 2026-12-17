import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import type { NextFunction, Request as ExpressRequest, Response } from "dep:express";
import { requireUser } from "./authGuard.ts";

function mockRes() {
  return {
    statusCode: 200,
    body: undefined as unknown,
    status(code: number) {
      this.statusCode = code;
      return this;
    },
    headers: {} as Record<string, string>,
    set(k: string, v: string) {
      this.headers[k] = v;
    },
    json(payload: unknown) {
      this.body = payload;
      return this;
    },
  };
}

function run(req: unknown) {
  const res = mockRes();
  let called = false;
  const next: NextFunction = () => {
    called = true;
  };
  requireUser()(req as ExpressRequest, res as unknown as Response, next);
  return { res, nextCalled: called };
}

describe("requireUser", () => {
  it("401 JSON-RPC when neither a session user nor a stateless user is present", () => {
    const { res, nextCalled } = run({ headers: {}, session: {} });
    assertEquals(nextCalled, false);
    assertEquals(res.statusCode, 401);
    assertEquals(res.body, {
      id: 1,
      jsonrpc: "2.0",
      error: { code: 401, data: "Error", message: "Unauthorized Error" },
    });
  });

  it("401 when the request carries no session at all", () => {
    const { res, nextCalled } = run({ headers: {} });
    assertEquals(nextCalled, false);
    assertEquals(res.statusCode, 401);
  });

  it("continues with a session user", () => {
    const { res, nextCalled } = run({ headers: {}, session: { user: { _id: 7 } } });
    assertEquals(nextCalled, true);
    assertEquals(res.statusCode, 200);
  });

  it("continues with a stateless (access token) user", () => {
    const { res, nextCalled } = run({ headers: {}, stateless: { user: { operator_id: 1 } } });
    assertEquals(nextCalled, true);
    assertEquals(res.statusCode, 200);
  });

  it("401 problem+json à partir de la v3.5", () => {
    for (const originalUrl of ["/v3.5/journeys", "/v3.6/external-campaigns"]) {
      const { res } = run({ headers: {}, originalUrl });
      assertEquals(res.statusCode, 401);
      assertEquals(res.headers["Content-Type"], "application/problem+json");
      assertEquals(res.body, {
        type: "https://tech.covoiturage.beta.gouv.fr/problems/unauthorized",
        title: "Authentification requise",
        status: 401,
        detail: "Authentification requise ou invalide.",
      });
    }
  });

  it("401 JSON-RPC inchangé en v3.4", () => {
    const { res } = run({ headers: {}, originalUrl: "/v3.4/journeys" });
    assertEquals(res.body, {
      id: 1,
      jsonrpc: "2.0",
      error: { code: 401, data: "Error", message: "Unauthorized Error" },
    });
  });
});
