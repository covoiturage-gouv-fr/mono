import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertObjectMatch } from "#/lib/test/assert.ts";
import {
  type ContextType,
  handler,
  type ParamsType,
  provider,
  type ProviderInterface,
  type ResultType,
  serviceProvider,
} from "#/ilos/common/index.ts";
import { Action } from "./Action.ts";
import { Kernel } from "./Kernel.ts";
import { ServiceProvider } from "./ServiceProvider.ts";

describe("Foundation: Kernel", () => {
  async function setup() {
    class Test implements ProviderInterface {
      static readonly ilos = provider();

      protected base = "";
      boot() {
        this.base = "Hello";
      }
      hello(name: string) {
        const response = `${this.base} ${name}`;
        this.base = "Hi";
        return response;
      }
    }

    class BasicAction extends Action {
      static readonly ilos = handler({
        service: "string",
        method: "hi",
      });
      static readonly inject = [Test] as const;

      private test: Test;
      constructor(test: Test) {
        super();
        this.test = test;
      }
      protected async handle(
        params: ParamsType,
        context: ContextType,
      ): Promise<ResultType> {
        if ("name" in params) {
          let from = "";
          if (context?.call?.user?.name) {
            from = ` from ${context.call.user.name}`;
          }
          return this.test.hello(`${params.name}${from}`);
        }
        throw new Error("Missing arguments");
      }
    }

    class BasicTwoAction extends Action {
      static readonly ilos = handler({
        service: "math",
        method: "add",
      });
      static readonly inject = [Test] as const;

      private test: Test;
      constructor(test: Test) {
        super();
        this.test = test;
      }
      protected async handle(
        params: ParamsType,
        _context: ContextType,
      ): Promise<ResultType> {
        let count = 0;
        if ("add" in params) {
          const { add } = params;
          add.forEach((param: number) => {
            count += param;
          });
        } else {
          throw new Error("Please provide add param");
        }
        return this.test.hello(String(count));
      }
    }

    class BasicTwoServiceProvider extends ServiceProvider {
      static readonly ilos = serviceProvider({
        providers: [Test],
        handlers: [BasicTwoAction],
      });
    }

    class BasicServiceProvider extends ServiceProvider {
      static readonly ilos = serviceProvider({
        providers: [Test],
        children: [BasicTwoServiceProvider],
        handlers: [BasicAction],
      });
    }

    class BasicKernel extends Kernel {
      static readonly ilos = serviceProvider({
        children: [BasicServiceProvider],
      });
    }

    const kernel = new BasicKernel();
    await kernel.bootstrap();

    return {
      kernel,
    };
  }

  it("should work with single call", async () => {
    const { kernel } = await setup();

    const response = await kernel.handle({
      jsonrpc: "2.0",
      id: 1,
      method: "math:add",
      params: {
        add: [1, 2],
      },
    });

    /**
     * response should not be 'void'
     * response should not be an array
     * response should match the expected object
     */
    assert.notDeepStrictEqual(response, undefined);
    assert.notDeepStrictEqual(Array.isArray(response), true);
    response && assertObjectMatch(response, {
      jsonrpc: "2.0",
      id: 1,
      result: "Hello 3",
    });
  });

  it("should work with a batch", async () => {
    const { kernel } = await setup();
    const response = await kernel.handle([
      {
        jsonrpc: "2.0",
        id: 1,
        method: "math:add",
        params: {
          add: [1, 2],
        },
      },
      {
        jsonrpc: "2.0",
        id: 2,
        method: "math:add",
        params: {
          add: [1, 5],
        },
      },
    ]);

    /**
     * response should not be 'void'
     * response should be an array
     * response should match the expected array
     */
    assert.notDeepStrictEqual(response, undefined);
    assert.deepStrictEqual(Array.isArray(response), true);
    response && assert.deepStrictEqual(response, [
      {
        jsonrpc: "2.0",
        id: 1,
        result: "Hello 3",
      },
      {
        jsonrpc: "2.0",
        id: 2,
        result: "Hi 6",
      },
    ]);
  });

  it("should return an error if service is unknown", async () => {
    const { kernel } = await setup();
    const response = await kernel.handle({
      jsonrpc: "2.0",
      id: 1,
      method: "nope:add",
      params: {
        add: [1, 2],
      },
    });

    /**
     * response should not be 'void'
     * response should not be an array
     * response should match the expected object
     */
    assert.notDeepStrictEqual(response, undefined);
    assert.notDeepStrictEqual(Array.isArray(response), true);
    response && assertObjectMatch(response, {
      jsonrpc: "2.0",
      id: 1,
      error: {
        code: -32601,
        data: "Handler not found for nope:add",
        message: "Method not found",
      },
    });
  });

  it("should return an error if method throws an error", async () => {
    const { kernel } = await setup();
    const response = await kernel.handle({
      jsonrpc: "2.0",
      id: 1,
      method: "math:add",
      params: {},
    });

    /**
     * response should not be 'void'
     * response should not be an array
     * response should match the expected object
     */
    assert.notDeepStrictEqual(response, undefined);
    assert.notDeepStrictEqual(Array.isArray(response), true);
    response && assertObjectMatch(response, {
      jsonrpc: "2.0",
      id: 1,
      error: {
        code: -32000,
        message: "Server error",
        data: "Please provide add param",
      },
    });
  });

  it("should work when call has context", async () => {
    const { kernel } = await setup();
    await kernel.bootstrap();
    const response = await kernel.handle({
      jsonrpc: "2.0",
      id: 1,
      method: "string:hi",
      params: {
        params: {
          name: "Jon",
        },
        _context: {
          channel: {
            service: "",
          },
          call: {
            user: {
              name: "Nicolas",
            },
          },
        },
      },
    });

    assert.notDeepStrictEqual(response, undefined);
    assert.notDeepStrictEqual(Array.isArray(response), true);
    response && assertObjectMatch(response, {
      jsonrpc: "2.0",
      id: 1,
      result: "Hello Jon from Nicolas",
    });
  });

  it("should work with notify call", async () => {
    const { kernel } = await setup();

    const response = await kernel.handle({
      jsonrpc: "2.0",
      method: "string:hi",
      params: {
        params: {
          name: "Jon",
        },
        _context: {
          channel: {
            service: "",
          },
          call: {
            user: {
              name: "Nicolas",
            },
          },
        },
      },
    });

    assert.deepStrictEqual(response, undefined);
  });
});
