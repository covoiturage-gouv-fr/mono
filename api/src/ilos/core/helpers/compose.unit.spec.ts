import assert from "node:assert/strict";
import { describe, it } from "node:test";
import type { ContextType, MiddlewareInterface, NextFunction, ParamsType, ResultType } from "#/ilos/common/index.ts";
import { compose } from "./compose.ts";

describe("Helpers: compose", () => {
  it("compose works", async () => {
    class MiddlewareOne implements MiddlewareInterface {
      async process(
        params: { name: string },
        context: ContextType,
        next?: NextFunction,
        _options?: unknown,
      ): Promise<ResultType> {
        const { name } = params;
        return next && next({ name: `${name} Stark` }, context);
      }
    }
    class MiddlewareTwo implements MiddlewareInterface {
      async process(
        params: ParamsType,
        context: ContextType,
        next?: NextFunction,
        _options?: unknown,
      ): Promise<ResultType> {
        const result = next && await next(params, context);
        return `${result} !!!`;
      }
    }
    class MiddlewareThree implements MiddlewareInterface {
      async process(
        params: { name: string },
        context: ContextType,
        next?: NextFunction,
        options?: unknown,
      ): Promise<ResultType> {
        const { name } = params;
        const { greeting } = options as { greeting: string };
        const result = next && await next(`${greeting} ${name}`, context);
        return `${result}, welcome`;
      }
    }
    async function last(
      params: string,
      _context: ContextType,
    ): Promise<ResultType> {
      return params;
    }
    const call = compose([new MiddlewareOne(), new MiddlewareTwo(), [
      new MiddlewareThree(),
      { greeting: "Hello" },
    ]]);
    const result = await call(
      { name: "Arya" },
      { channel: { service: "test" } },
      last,
    );
    assert.deepStrictEqual(result, "Hello Arya Stark, welcome !!!");
  });
});
