import assert from "node:assert/strict";
import { it } from "node:test";
import { notFoundMiddleware } from "./notFoundMiddleware.ts";

function run(originalUrl?: string) {
  const out = { status: 0, body: undefined as unknown, headers: {} as Record<string, string> };
  const res = {
    set: (k: string, v: string) => (out.headers[k] = v),
    status(code: number) {
      out.status = code;
      return { json: (b: unknown) => (out.body = b) };
    },
  };
  // deno-lint-ignore no-explicit-any
  notFoundMiddleware({ originalUrl } as any, res as any, (() => {}) as any);
  return out;
}

it("répond un 404 JSON plutôt qu'une page HTML", () => {
  const { status, body } = run();
  assert.deepStrictEqual(status, 404);
  assert.deepStrictEqual((body as { error: { message: string } }).error.message, "Not Found");
});

it("route inconnue avant la v3.5 : enveloppe JSON-RPC inchangée", () => {
  for (const url of ["/v3.4/nope", "/v3/nope", "/nope"]) {
    const { status, body } = run(url);
    assert.deepStrictEqual(status, 404);
    assert.deepStrictEqual(body, {
      id: 1,
      jsonrpc: "2.0",
      error: { code: 404, data: "NotFound", message: "Not Found" },
    });
  }
});

it("route inconnue en v3.5 et v3.6 : problem+json not-found", () => {
  for (const url of ["/v3.5/nope", "/v3.6/journeys/x/unknown?a=1"]) {
    const { status, body, headers } = run(url);
    assert.deepStrictEqual(status, 404);
    assert.deepStrictEqual(headers["Content-Type"], "application/problem+json");
    assert.deepStrictEqual(body, {
      type: "https://tech.covoiturage.beta.gouv.fr/problems/not-found",
      title: "Ressource introuvable",
      status: 404,
      detail: "La route demandée n'existe pas.",
    });
  }
});
