import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { mapStatusCode } from "./mapStatusCode.ts";

describe("mapStatusCode", () => {
  it("RPC/HTTP status codes mapping: regular -> 200", () => {
    assert.deepStrictEqual(
      mapStatusCode({
        id: 1,
        jsonrpc: "2.0",
        result: {},
      }),
      200,
    );
  });

  it("RPC/HTTP status codes mapping: notification -> 204", () => {
    assert.deepStrictEqual(mapStatusCode(), 204);
  });

  it("RPC/HTTP status codes mapping: Parse error -> 422", () => {
    assert.deepStrictEqual(
      mapStatusCode({
        id: 1,
        jsonrpc: "2.0",
        error: { code: -32700, message: "Parse error" },
      }),
      422,
    );
  });

  it("RPC/HTTP status codes mapping: Invalid Request -> 400", () => {
    assert.deepStrictEqual(
      mapStatusCode({
        id: 1,
        jsonrpc: "2.0",
        error: { code: -32600, message: "Invalid Request" },
      }),
      400,
    );
  });

  it("RPC/HTTP status codes mapping: Invalid Params -> 400", () => {
    assert.deepStrictEqual(
      mapStatusCode({
        id: 1,
        jsonrpc: "2.0",
        error: { code: -32602, message: "Invalid Params" },
      }),
      400,
    );
  });

  it("RPC/HTTP status codes mapping: Method not found -> 405", () => {
    assert.deepStrictEqual(
      mapStatusCode({
        id: 1,
        jsonrpc: "2.0",
        error: { code: -32601, message: "Method not found" },
      }),
      405,
    );
  });

  it("RPC/HTTP status codes mapping: Internal error -> 500", () => {
    assert.deepStrictEqual(
      mapStatusCode({
        id: 1,
        jsonrpc: "2.0",
        error: { code: -32603, message: "Internal error" },
      }),
      500,
    );
  });

  it("RPC/HTTP status codes mapping: Server error 32000 -> 500", () => {
    assert.deepStrictEqual(
      mapStatusCode({
        id: 1,
        jsonrpc: "2.0",
        error: { code: -32000, message: "Server error" },
      }),
      500,
    );
  });

  it("RPC/HTTP status codes mapping: Server error 32099 -> 500", () => {
    assert.deepStrictEqual(
      mapStatusCode({
        id: 1,
        jsonrpc: "2.0",
        error: { code: -32000, message: "Server error" },
      }),
      500,
    );
  });

  it("RPC/HTTP status codes mapping: Unauthorized -> 401", () => {
    assert.deepStrictEqual(
      mapStatusCode({
        id: 1,
        jsonrpc: "2.0",
        error: { code: -32501, message: "Unauthorized" },
      }),
      401,
    );
  });

  it("RPC/HTTP status codes mapping: Forbidden -> 403", () => {
    assert.deepStrictEqual(
      mapStatusCode({
        id: 1,
        jsonrpc: "2.0",
        error: { code: -32503, message: "Forbidden" },
      }),
      403,
    );
  });

  it("RPC/HTTP status codes mapping: Conflict -> 409", () => {
    assert.deepStrictEqual(
      mapStatusCode({
        id: 1,
        jsonrpc: "2.0",
        error: { code: -32509, message: "Conflict" },
      }),
      409,
    );
  });

  it("RPC/HTTP status codes mapping: handles array response", () => {
    assert.deepStrictEqual(
      mapStatusCode([{
        id: 1,
        error: { data: "email conflict", code: -32509, message: "Conflict" },
        jsonrpc: "2.0",
      }]),
      409,
    );
  });
});
