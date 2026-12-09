import { assertEquals, assertFalse } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { stub } from "dep:testing-mock";
import { ServiceUnavailableException, UnauthorizedException } from "@/ilos/common/index.ts";
import { logger } from "@/lib/logger/index.ts";
import { errorHandlerMiddleware } from "./errorHandlerMiddleware.ts";

function callHandler(errMessage: string, errName = "Error", extra: object = {}, originalUrl?: string) {
  const err = Object.assign(new Error(errMessage), extra);
  err.name = errName;
  const req = { body: { id: 1, method: "test" }, originalUrl };
  let capturedStatus = 0;
  const headers: Record<string, string> = {};
  // deno-lint-ignore no-explicit-any
  let capturedBody: any = null;
  const res = {
    headersSent: false,
    set(name: string, value: string) {
      headers[name] = value;
    },
    status(code: number) {
      capturedStatus = code;
      return {
        json(data: unknown) {
          capturedBody = data;
        },
      };
    },
  };
  // deno-lint-ignore no-explicit-any
  errorHandlerMiddleware(err, req as any, res as any, (() => {}) as any);
  return { status: capturedStatus, body: capturedBody, headers };
}

describe("errorHandlerMiddleware", () => {
  it("returns 400 for Bad Request Error", () => {
    const res = callHandler("Bad Request Error");
    assertEquals(res.status, 400);
  });

  it("returns 400 for Validation Error", () => {
    const res = callHandler("Validation Error");
    assertEquals(res.status, 400);
  });

  it("returns 401 for Unauthorized Error", () => {
    const res = callHandler("Unauthorized Error");
    assertEquals(res.status, 401);
  });

  it("returns 403 for Forbidden Error", () => {
    const res = callHandler("Forbidden Error");
    assertEquals(res.status, 403);
  });

  it("returns 404 for Not Found Error", () => {
    const res = callHandler("Not Found Error");
    assertEquals(res.status, 404);
  });

  it("returns 409 for Conflict Error", () => {
    const res = callHandler("Conflict Error");
    assertEquals(res.status, 409);
  });

  it("returns 429 for Too Many Requests Error", () => {
    const res = callHandler("Too Many Requests Error");
    assertEquals(res.status, 429);
  });

  it("returns 503 with Retry-After and a generic body for ServiceUnavailableException", () => {
    const res = callHandler("Service Unavailable", "Error", new ServiceUnavailableException());
    assertEquals(res.status, 503);
    assertEquals(res.headers["Retry-After"], "5");
    assertEquals(res.body.error.code, 503);
    assertEquals(res.body.error.message, "Service Unavailable");
  });

  it("sets no Retry-After on a 500", () => {
    assertEquals(callHandler("boom").headers["Retry-After"], undefined);
  });

  it("returns 500 for Internal Server Error", () => {
    const res = callHandler("Internal Server Error");
    assertEquals(res.status, 500);
  });

  it("returns 400 for a malformed JSON body (body-parser)", () => {
    const res = callHandler("Unexpected token } in JSON", "SyntaxError", {
      status: 400,
      statusCode: 400,
      expose: true,
      type: "entity.parse.failed",
    });
    const body = res.body as { error: { code: number; message: string; data: string } };
    assertEquals(res.status, 400);
    assertEquals(body.error.message, "Bad Request");
    assertEquals(body.error.data, "Bad Request");
  });

  it("returns 400 for a path that cannot be decoded (Express)", () => {
    const res = callHandler("Failed to decode param '%ff'", "URIError", { status: 400, statusCode: 400 });
    assertEquals(res.status, 400);
  });

  it("keeps the client status of an oversized body", () => {
    assertEquals(callHandler("too large", "PayloadTooLargeError", { statusCode: 413, expose: true }).status, 413);
  });

  it("ignores a 4xx status carried by an error that is not a client error of the server", () => {
    assertEquals(callHandler("upstream", "AxiosError", { status: 404 }).status, 500);
  });

  it("ignores a 5xx status carried by the error", () => {
    assertEquals(callHandler("boom", "Error", { status: 503 }).status, 500);
  });

  it("returns 500 for unknown errors", () => {
    const res = callHandler("Something unexpected happened", "TypeError");
    assertEquals(res.status, 500);
  });

  it("exposes error details for non-500 responses", () => {
    const res = callHandler("Bad Request Error", "ValidationError");
    const body = res.body as { error: { data: string; message: string } };
    assertEquals(body.error.data, "ValidationError");
    assertEquals(body.error.message, "Bad Request Error");
  });

  it("hides error details for 500 responses", () => {
    const res = callHandler("pg: relation 'secret_table' does not exist", "DatabaseError");
    const body = res.body as { error: { code: number; data: string; message: string } };
    assertEquals(body.error.code, 500);
    assertEquals(body.error.data, "Error");
    assertEquals(body.error.message, "Internal Server Error");
  });

  it("hides error details for explicit Internal Server Error", () => {
    const res = callHandler("Internal Server Error", "CustomInternalError");
    const body = res.body as { error: { data: string; message: string } };
    assertEquals(body.error.data, "Error");
    assertEquals(body.error.message, "Internal Server Error");
  });

  it("returns valid JSON-RPC 2.0 envelope", () => {
    const res = callHandler("Not Found Error");
    const body = res.body as { id: number; jsonrpc: string; error: { code: number } };
    assertEquals(body.id, 1);
    assertEquals(body.jsonrpc, "2.0");
    assertEquals(body.error.code, 404);
  });

  it("journalise au format [http] sans le message d'erreur", () => {
    using warn = stub(logger, "warn");
    const req = {
      method: "POST",
      originalUrl: "/v3.1/journeys?token=secret",
      baseUrl: "",
      route: { path: "/:api_version/journeys" },
      body: { email: "a@b.fr" },
    };
    const res = { headersSent: true };
    // deno-lint-ignore no-explicit-any
    errorHandlerMiddleware(new UnauthorizedException("token de jean@ex.fr"), req as any, res as any, (() => {}) as any);
    const line = warn.calls[0].args[0] as string;
    assertEquals(
      line,
      "[http] error status=401 error=UnauthorizedException method=POST route=/v3.1/journeys route_pattern=/:api_version/journeys",
    );
    assertFalse(line.includes("jean"));
    assertFalse(line.includes("secret"));
    assertEquals(req.body, { email: "a@b.fr" });
  });

  it("réserve le niveau error aux 5xx", () => {
    using error = stub(logger, "error");
    using warn = stub(logger, "warn");
    callHandler("Internal Server Error");
    callHandler("Not Found Error");
    assertEquals(error.calls.length, 1);
    assertEquals(warn.calls.length, 1);
  });

  describe("v3.5+ (problem+json)", () => {
    const T = "https://tech.covoiturage.beta.gouv.fr/problems/";
    const at = "/v3.5/journeys";

    it("JSON illisible : 400 invalid-request", () => {
      const res = callHandler("Unexpected token } in JSON", "SyntaxError", { status: 400, expose: true }, at);
      assertEquals(res.status, 400);
      assertEquals(res.headers["Content-Type"], "application/problem+json");
      assertEquals(res.body.type, `${T}invalid-request`);
      assertEquals(res.body.status, 400);
    });

    it("chemin mal encodé : 400 invalid-request", () => {
      const res = callHandler("Failed to decode param", "URIError", { status: 400 }, "/v3.6/journeys/%ff");
      assertEquals(res.body.type, `${T}invalid-request`);
    });

    it("corps trop gros : 413 payload-too-large", () => {
      const res = callHandler("too large", "PayloadTooLargeError", { statusCode: 413, expose: true }, at);
      assertEquals([res.status, res.body.type], [413, `${T}payload-too-large`]);
    });

    it("exception ILOS : type par statut, 401", () => {
      const res = callHandler("Unauthorized", "Error", new UnauthorizedException("jeton expiré"), at);
      assertEquals([res.status, res.body.type, res.body.detail], [
        401,
        `${T}unauthorized`,
        "Authentification requise ou invalide.",
      ]);
    });

    it("503 : service-unavailable avec Retry-After", () => {
      const res = callHandler("x", "Error", new ServiceUnavailableException("jwks timeout"), at);
      assertEquals([res.status, res.body.type, res.headers["Retry-After"]], [503, `${T}service-unavailable`, "5"]);
      assertEquals(JSON.stringify(res.body).includes("jwks"), false);
    });

    it("erreur inconnue : 500 about:blank sans détail interne", () => {
      const res = callHandler("password authentication failed", "TypeError", {}, at);
      assertEquals(res.status, 500);
      assertEquals(res.body, {
        type: "about:blank",
        title: "Internal Server Error",
        status: 500,
        detail: "Une erreur interne est survenue.",
      });
    });

    it("v3.4 et /v3 gardent l'enveloppe JSON-RPC", () => {
      for (const url of ["/v3.4/journeys", "/v3/journeys", "/v3.3/journeys", "/journeys"]) {
        const res = callHandler("Unauthorized", "Error", new UnauthorizedException("x"), url);
        assertEquals(res.body.jsonrpc, "2.0");
        assertEquals(res.headers["Content-Type"], undefined);
      }
    });
  });
});
