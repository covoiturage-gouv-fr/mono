import assert from "node:assert/strict";
import { describe, it } from "node:test";
import type { Request, Response } from "express";
import { flushCacheHandler } from "./flushCacheHandler.ts";

describe("flushCacheHandler", () => {
  it("répond 200 en JSON simple, sans enveloppe JSON-RPC", async () => {
    const prefixes: string[] = [];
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
    const handler = flushCacheHandler((prefix) => {
      prefixes.push(prefix);
      return Promise.resolve({ size: 2, pattern: "routecache:geo:*" });
    });
    await new Promise<void>((resolve, reject) => {
      handler({ query: { prefix: "geo" } } as unknown as Request, res as unknown as Response, reject);
      setImmediate(resolve);
    });
    assert.deepEqual(prefixes, ["geo"]);
    assert.equal(out.status, 200);
    assert.deepEqual(out.body, { size: 2, pattern: "routecache:geo:*" });
  });

  it("vide tout par défaut", async () => {
    const prefixes: string[] = [];
    const res = { status: () => res, json: () => res };
    const handler = flushCacheHandler((prefix) => {
      prefixes.push(prefix);
      return Promise.resolve({ size: 0, pattern: "routecache:*" });
    });
    await new Promise<void>((resolve, reject) => {
      handler({ query: {} } as unknown as Request, res as unknown as Response, reject);
      setImmediate(resolve);
    });
    assert.deepEqual(prefixes, ["*"]);
  });
});
