import assert from "node:assert/strict";
import { describe, it } from "node:test";
import process from "node:process";

// Valeurs de configuration lues à l'import, jamais utilisées pour se connecter.
process.env.APP_POSTGRES_URL ??= "postgres://";
process.env.APP_REDIS_URL ??= "redis://";

const { HttpTransport } = await import("./HttpTransport.ts");

const mask = (response: unknown, status: number) =>
  // deno-lint-ignore no-explicit-any
  (Object.create(HttpTransport.prototype) as any).maskInternalError(response, status);

const internal = { id: 1, jsonrpc: "2.0", error: { code: -32603, data: 'relation "x" does not exist', message: "pg" } };
const forbidden = { id: 2, jsonrpc: "2.0", error: { code: -32503, data: "Forbidden", message: "Forbidden Error" } };
const ok = { id: 3, jsonrpc: "2.0", result: { a: 1 } };

describe("HttpTransport.maskInternalError", () => {
  it("masque une erreur interne unitaire", () => {
    assert.deepStrictEqual(mask(internal, 500).error, {
      code: -32603,
      data: "Error",
      message: "Internal Server Error",
    });
  });

  it("masque les erreurs internes d'un lot (statut global 200), pas les autres réponses", () => {
    const out = mask([internal, forbidden, ok], 200);
    assert.deepStrictEqual(out[0].error.message, "Internal Server Error");
    assert.deepStrictEqual(out[0].error.data, "Error");
    assert.deepStrictEqual(out[1], forbidden);
    assert.deepStrictEqual(out[2], ok);
  });

  it("masque un lot d'un seul élément en erreur interne", () => {
    assert.deepStrictEqual(mask([internal], 500)[0].error.message, "Internal Server Error");
  });
});
