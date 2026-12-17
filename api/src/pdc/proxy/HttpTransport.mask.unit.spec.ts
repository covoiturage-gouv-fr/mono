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

describe("HttpTransport.maskInternalError", () => {
  it("masque une erreur interne unitaire", () => {
    assert.deepStrictEqual(mask(internal, 500).error, {
      code: -32603,
      data: "Error",
      message: "Internal Server Error",
    });
  });

  it("laisse intacte une erreur client", () => {
    assert.deepStrictEqual(mask(forbidden, 403), forbidden);
  });
});
