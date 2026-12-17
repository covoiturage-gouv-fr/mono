import assert from "node:assert/strict";
import { describe, it } from "node:test";
import type { NextFunction } from "#/ilos/common/index.ts";
import {
  children,
  ConfigInterfaceResolver,
  type ContextType,
  handler,
  kernel,
  middleware,
  type ParamsType,
  provider,
  type ProviderInterface,
  type ResultType,
  serviceProvider,
} from "#/ilos/common/index.ts";
import { Action } from "./Action.ts";
import { Kernel } from "./Kernel.ts";
import { ServiceProvider as ParentServiceProvider } from "./ServiceProvider.ts";

describe("Foundation: ServiceProvider", () => {
  const defaultContext = { channel: { service: "" } };

  it("should register handler", async () => {
    class BasicAction extends Action {
      static readonly ilos = handler({
        service: "test",
        method: "add",
      });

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
        }
        return count;
      }
    }

    class BasicServiceProvider extends ParentServiceProvider {
      static readonly ilos = serviceProvider({
        handlers: [BasicAction],
      });
    }

    const sp = new BasicServiceProvider();
    await sp.register();
    await sp.init();

    const container = sp.getContainer();
    const response = await container.getHandler({
      service: "test",
      method: "add",
    })({
      params: {},
      context: defaultContext,
      method: "",
    });
    assert.deepStrictEqual(response, 0);
  });

  it("should register handler with extension", async () => {
    abstract class TestResolver {
      hello(_name: string) {
        throw new Error();
      }
    }

    class Test implements ProviderInterface {
      static readonly ilos = provider();

      protected base: string = "";
      boot() {
        this.base = "Hello";
      }
      hello(name: string) {
        return `${this.base} ${name}`;
      }
    }

    class BasicAction extends Action {
      static readonly ilos = handler({
        service: "test",
        method: "hi",
      });
      static readonly inject = [TestResolver] as const;

      private test: TestResolver;
      constructor(test: TestResolver) {
        super();
        this.test = test;
      }
      protected async handle(
        params: ParamsType,
        _context: ContextType,
      ): Promise<ResultType> {
        if ("name" in params) {
          return this.test.hello(params.name);
        }
        throw new Error("Missing arguments");
      }
    }

    class BasicServiceProvider extends ParentServiceProvider {
      static readonly ilos = serviceProvider({
        providers: [[TestResolver, new Test()]],
        handlers: [BasicAction],
      });
    }

    const sp = new BasicServiceProvider();
    await sp.register();
    await sp.init();

    const container = sp.getContainer();
    const handlerInstance = container.getHandler({
      service: "test",
      method: "hi",
    });
    const response = await handlerInstance({
      method: "fake",
      params: { name: "Sam" },
      context: defaultContext,
    });
    assert.deepStrictEqual(response, " Sam");
  });

  it("should register handler with alias and nested service providers", async () => {
    abstract class TestResolver {
      hello(_name: string) {
        throw new Error();
      }
    }

    class Test implements ProviderInterface {
      static readonly ilos = provider({
        identifier: TestResolver,
      });

      protected base: string = "";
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
        service: "test",
        method: "hi",
      });
      static readonly inject = [TestResolver] as const;

      private test: TestResolver;
      constructor(test: TestResolver) {
        super();
        this.test = test;
      }
      protected async handle(
        params: ParamsType,
        _context: ContextType,
      ): Promise<ResultType> {
        if ("name" in params) {
          return this.test.hello(params.name);
        }
        throw new Error("Missing arguments");
      }
    }

    class BasicTwoAction extends Action {
      static readonly ilos = handler({
        service: "test",
        method: "add",
      });
      static readonly inject = [TestResolver] as const;

      private test: TestResolver;
      constructor(test: TestResolver) {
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
        }
        return this.test.hello(String(count));
      }
    }

    class BasicTwoServiceProvider extends ParentServiceProvider {
      static readonly ilos = serviceProvider({
        providers: [Test],
        handlers: [BasicTwoAction],
      });
    }

    class BasicServiceProvider extends ParentServiceProvider {
      static readonly ilos = serviceProvider({
        providers: [Test],
        children: [BasicTwoServiceProvider],
        handlers: [BasicAction],
      });
    }

    const sp = new BasicServiceProvider();
    await sp.register();
    await sp.init();

    const container = sp.getContainer();
    const handlerInstance = container.getHandler({
      service: "test",
      method: "hi",
    });
    const response = await handlerInstance({
      method: "fake",
      params: { name: "Sam" },
      context: defaultContext,
    });
    assert.deepStrictEqual(response, "Hello Sam");

    const handlerTwoInstance = container.getHandler({
      service: "test",
      method: "add",
    });
    const responseTwo = await handlerTwoInstance({
      method: "fake",
      params: { add: [21, 21] },
      context: defaultContext,
    });
    assert.deepStrictEqual(responseTwo, "Hello 42");

    const responseTwoBis = await handlerTwoInstance({
      method: "fake",
      params: { add: [21, 21] },
      context: defaultContext,
    });
    assert.deepStrictEqual(responseTwoBis, "Hi 42");
  });
  it("registers children in their own child container", async () => {
    class PingAction extends Action {
      static readonly ilos = handler({ service: "child", method: "ping" });

      protected override async handle(): Promise<ResultType> {
        return "pong";
      }
    }
    class ChildServiceProvider extends ParentServiceProvider {
      static readonly ilos = serviceProvider({ handlers: [PingAction] });
    }
    class RootServiceProvider extends ParentServiceProvider {
      static readonly ilos = serviceProvider({ children: [ChildServiceProvider] });
    }
    const sp = new RootServiceProvider();
    await sp.register();
    await sp.init();
    const container = sp.getContainer();
    const child = container.get(ChildServiceProvider);
    assert(child instanceof ChildServiceProvider);
    assert.deepStrictEqual(container.getAll(children), [child]);
    assert.strictEqual(child.getContainer().parent, container);
    const ping = container.getHandler({ signature: "child:ping" });
    assert.deepStrictEqual(await ping({ method: "", params: {}, context: defaultContext }), "pong");
  });

  it("binds middlewares by alias and handlers use them", async () => {
    class Upper {
      static readonly ilos = middleware();

      async process(params: ParamsType, context: ContextType, next: NextFunction) {
        return String(await next(params, context)).toUpperCase();
      }
    }
    class EchoAction extends Action {
      static readonly ilos = handler({ service: "mw", method: "echo", middlewares: ["upper"] });

      protected override async handle(params: ParamsType): Promise<ResultType> {
        return params.text;
      }
    }
    class MwServiceProvider extends ParentServiceProvider {
      static readonly ilos = serviceProvider({ middlewares: [["upper", Upper]], handlers: [EchoAction] });
    }
    const sp = new MwServiceProvider();
    await sp.register();
    await sp.init();
    const echo = sp.getContainer().getHandler({ signature: "mw:echo" });
    assert.deepStrictEqual(await echo({ method: "", params: { text: "hi" }, context: defaultContext }), "HI");
  });

  it("inherits extension config per key from the parent kernel", async () => {
    class Inherited {
      static readonly ilos = provider();
    }
    class InheritAction extends Action {
      static readonly ilos = handler({ service: "inherit", method: "get" });

      protected override async handle(): Promise<ResultType> {
        return "inherited";
      }
    }
    class InheritServiceProvider extends ParentServiceProvider {
      static readonly ilos = serviceProvider({ handlers: [InheritAction] });
    }
    class ParentKernel extends Kernel {
      static readonly ilos = kernel({ config: { hello: { world: "from parent" } }, providers: [Inherited] });
    }
    class ChildKernel extends ParentKernel {
      static override readonly ilos = kernel({ children: [InheritServiceProvider] });
    }
    const k = new ChildKernel();
    await k.bootstrap();
    const container = k.getContainer();
    assert(container.isBound(Inherited));
    assert.deepStrictEqual(container.get(ConfigInterfaceResolver).get("hello.world"), "from parent");
    assert.deepStrictEqual(await k.call("inherit:get", {}, defaultContext), "inherited");
  });
});
