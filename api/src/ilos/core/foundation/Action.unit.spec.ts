import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import {
  type ContextType,
  type FunctionalHandlerInterface,
  handler,
  type HandlerInterface,
  middleware,
  type MiddlewareInterface,
  type NewableType,
  type ParamsType,
  type ResultType,
  serviceProvider,
} from "#/ilos/common/index.ts";
import type { NextFunction } from "#/ilos/common/index.ts";
import { Action } from "./Action.ts";
import { Kernel as AbstractKernel } from "./Kernel.ts";

describe("Foundation: Action", () => {
  function setup() {
    const defaultContext = {
      channel: {
        service: "",
      },
    };

    class MinusMiddleware implements MiddlewareInterface {
      static readonly ilos = middleware();

      async process(
        params: ParamsType,
        context: ContextType,
        next: NextFunction,
      ) {
        const result = await next(params, context);
        return result - 1;
      }
    }

    class HelloMiddleware implements MiddlewareInterface {
      static readonly ilos = middleware();

      async process(
        params: ParamsType,
        context: ContextType,
        next: NextFunction,
      ) {
        const result = await next(params, context);
        return `hello ${result}?`;
      }
    }

    class WorldMiddleware implements MiddlewareInterface {
      static readonly ilos = middleware();

      async process(
        params: ParamsType,
        context: ContextType,
        next: NextFunction,
      ) {
        const result = await next(params, context);
        return `world ${result}!`;
      }
    }

    async function build(
      action: NewableType<HandlerInterface>,
    ): Promise<FunctionalHandlerInterface> {
      class Kernel extends AbstractKernel {
        static readonly ilos = serviceProvider({
          handlers: [action],
          middlewares: [
            ["minus", MinusMiddleware],
            ["hello", HelloMiddleware],
            ["world", WorldMiddleware],
          ],
        });
      }
      const kernel = new Kernel();

      await kernel.bootstrap();
      return kernel
        .getContainer()
        .getHandlers()
        .map((h) => h.resolver as FunctionalHandlerInterface)
        .pop() as FunctionalHandlerInterface;
    }

    return {
      defaultContext,
      build,
    };
  }

  it("Action: works", async () => {
    const { defaultContext, build } = setup();
    class BasicAction extends Action {
      static readonly ilos = handler({
        service: "action",
        method: "test",
        middlewares: [],
      });

      protected async handle(
        params: ParamsType,
        _context: ContextType,
      ): Promise<ResultType> {
        let count = 0;
        if ("add" in params) {
          const { add } = params;
          add.forEach((param: ParamsType) => {
            count += param;
          });
        }
        return count;
      }
    }
    const action = await build(BasicAction);

    const result = await action({
      result: 0,
      method: "action:test",
      params: {
        add: [1, 1],
      },
      context: defaultContext,
    });
    assert.deepStrictEqual(result, 2);
  });

  it("Action: should work with middleware", async () => {
    const { defaultContext, build } = setup();
    class BasicAction extends Action {
      static readonly ilos = handler({
        service: "action",
        method: "test",
        middlewares: ["minus"],
      });

      protected async handle(
        params: ParamsType,
        _context: ContextType,
      ): Promise<ResultType> {
        let count = 0;
        if ("add" in params) {
          const { add } = params;
          add.forEach((param: ParamsType) => {
            count += param;
          });
        }
        return count;
      }
    }
    const action = await build(BasicAction);
    const result = await action({
      result: 0,
      method: "action:test",
      params: {
        add: [1, 1],
      },
      context: defaultContext,
    });

    assert.deepStrictEqual(result, 1);
  });

  it("Action: should work with ordered middleware", async () => {
    const { defaultContext, build } = setup();
    class BasicAction extends Action {
      static readonly ilos = handler({
        service: "action",
        method: "test",
        middlewares: ["hello", "world"],
      });

      protected async handle(
        params: ParamsType,
        _context: ContextType,
      ): Promise<ResultType> {
        let result = "";
        if ("name" in params) {
          result = params.name;
        }
        return result;
      }
    }
    const action = await build(BasicAction);
    const result = await action({
      result: "",
      method: "action:test",
      params: {
        name: "Sam",
      },
      context: defaultContext,
    });
    assert.deepStrictEqual(result, "hello world Sam!?");
  });

  it("should raise an error if no handle method is defined", async () => {
    const { defaultContext, build } = setup();
    class BasicAction extends Action {
      static readonly ilos = handler({
        service: "action",
        method: "test",
        middlewares: [],
      });
    }
    const action = await build(BasicAction);
    await assertRejects(
      async () => {
        await action({
          result: {},
          method: "action:test",
          params: {
            params: {
              name: "Sam",
            },
          },
          context: defaultContext,
        });
      },
      Error,
      "No implementation found",
    );
  });
});
