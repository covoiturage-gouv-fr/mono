import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertInstanceOf } from "@/lib/test/assert.ts";
import { ForbiddenException } from "@/ilos/common/index.ts";
import type { NextFunction, Request, Response } from "dep:express";
import { cacheMiddleware } from "./cacheMiddleware.ts";

function run(authToken: string, header?: string): unknown {
  const mw = cacheMiddleware({ enabled: false, driver: null, gzipped: false, authToken });
  let nextArg: unknown = "not-called";
  const next: NextFunction = (e?: unknown) => (nextArg = e);
  const req = { headers: header !== undefined ? { "x-route-cache-auth": header } : {} } as unknown as Request;
  mw.auth()(req, {} as Response, next);
  return nextArg;
}

describe("cacheMiddleware.auth", () => {
  it("passes with the right token", () => assert.deepStrictEqual(run("s3cret", "s3cret"), undefined));
  it("forbids a wrong token", () => assertInstanceOf(run("s3cret", "nope"), ForbiddenException));
  it("forbids a missing header", () => assertInstanceOf(run("s3cret"), ForbiddenException));
  it("errors when the server token is unset", () => {
    const e = run("", "anything");
    assertInstanceOf(e, Error);
    assert.deepStrictEqual((e as Error).message, "Please set APP_ROUTECACHE_AUTHTOKEN");
  });
});
