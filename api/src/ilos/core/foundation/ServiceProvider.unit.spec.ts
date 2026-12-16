import { assert, assertEquals, assertStrictEquals } from "dep:assert";
import { NextFunction } from "dep:express";
import { describe, it } from "dep:testing-bdd";
import {
  children,
  ConfigInterfaceResolver,
  ContextType,
  handler,
  kernel,
  middleware,
  ParamsType,
  provider,
  ProviderInterface,
  ResultType,
  serviceProvider,
} from "@/ilos/common/index.ts";
import { Action } from "./Action.ts";
import { Kernel } from "./Kernel.ts";
import { ServiceProvider as ParentServiceProvider } from "./ServiceProvider.ts";

describe("Foundation: ServiceProvider", () => {
  const defaultContext = { channel: { service: "" } };

  it("should register handler", async () => {
    @handler({
      service: "test",
      method: "add",
    })
    class BasicAction extends Action {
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

    @serviceProvider({
      handlers: [BasicAction],
    })
    class BasicServiceProvider extends ParentServiceProvider {}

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
    assertEquals(response, 0);
  });

  it("should register handler with extension", async () => {
    abstract class TestResolver {
      hello(_name: string) {
        throw new Error();
      }
    }

    @provider()
    class Test implements ProviderInterface {
      protected base: string = "";
      boot() {
        this.base = "Hello";
      }
      hello(name: string) {
        return `${this.base} ${name}`;
      }
    }

    @handler({
      service: "test",
      method: "hi",
    })
    class BasicAction extends Action {
      constructor(private test: TestResolver) {
        super();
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

    @serviceProvider({
      providers: [[TestResolver, new Test()]],
      handlers: [BasicAction],
    })
    class BasicServiceProvider extends ParentServiceProvider {}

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
    assertEquals(response, " Sam");
  });

  it("should register handler with alias and nested service providers", async () => {
    abstract class TestResolver {
      hello(_name: string) {
        throw new Error();
      }
    }

    @provider({
      identifier: TestResolver,
    })
    class Test implements ProviderInterface {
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

    @handler({
      service: "test",
      method: "hi",
    })
    class BasicAction extends Action {
      constructor(private test: TestResolver) {
        super();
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

    @handler({
      service: "test",
      method: "add",
    })
    class BasicTwoAction extends Action {
      constructor(private test: TestResolver) {
        super();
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

    @serviceProvider({
      providers: [Test],
      handlers: [BasicTwoAction],
    })
    class BasicTwoServiceProvider extends ParentServiceProvider {}

    @serviceProvider({
      providers: [Test],
      children: [BasicTwoServiceProvider],
      handlers: [BasicAction],
    })
    class BasicServiceProvider extends ParentServiceProvider {}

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
    assertEquals(response, "Hello Sam");

    const handlerTwoInstance = container.getHandler({
      service: "test",
      method: "add",
    });
    const responseTwo = await handlerTwoInstance({
      method: "fake",
      params: { add: [21, 21] },
      context: defaultContext,
    });
    assertEquals(responseTwo, "Hello 42");

    const responseTwoBis = await handlerTwoInstance({
      method: "fake",
      params: { add: [21, 21] },
      context: defaultContext,
    });
    assertEquals(responseTwoBis, "Hi 42");
  });
  it("registers children in their own child container", async () => {
    @handler({ service: "child", method: "ping" })
    class PingAction extends Action {
      protected override async handle(): Promise<ResultType> {
        return "pong";
      }
    }
    @serviceProvider({ handlers: [PingAction] })
    class ChildServiceProvider extends ParentServiceProvider {}
    @serviceProvider({ children: [ChildServiceProvider] })
    class RootServiceProvider extends ParentServiceProvider {}
    const sp = new RootServiceProvider();
    await sp.register();
    await sp.init();
    const container = sp.getContainer();
    const child = container.get(ChildServiceProvider);
    assert(child instanceof ChildServiceProvider);
    assertEquals(container.getAll(children), [child]);
    assertStrictEquals(child.getContainer().parent, container);
    const ping = container.getHandler({ signature: "child:ping" });
    assertEquals(await ping({ method: "", params: {}, context: defaultContext }), "pong");
  });

  it("binds middlewares by alias and handlers use them", async () => {
    @middleware()
    class Upper {
      async process(params: ParamsType, context: ContextType, next: NextFunction) {
        return String(await next(params, context)).toUpperCase();
      }
    }
    @handler({ service: "mw", method: "echo", middlewares: ["upper"] })
    class EchoAction extends Action {
      protected override async handle(params: ParamsType): Promise<ResultType> {
        return params.text;
      }
    }
    @serviceProvider({ middlewares: [["upper", Upper]], handlers: [EchoAction] })
    class MwServiceProvider extends ParentServiceProvider {}
    const sp = new MwServiceProvider();
    await sp.register();
    await sp.init();
    const echo = sp.getContainer().getHandler({ signature: "mw:echo" });
    assertEquals(await echo({ method: "", params: { text: "hi" }, context: defaultContext }), "HI");
  });

  it("inherits extension config per key from the parent kernel", async () => {
    @provider()
    class Inherited {}
    @handler({ service: "inherit", method: "get" })
    class InheritAction extends Action {
      protected override async handle(): Promise<ResultType> {
        return "inherited";
      }
    }
    @serviceProvider({ handlers: [InheritAction] })
    class InheritServiceProvider extends ParentServiceProvider {}
    @kernel({ config: { hello: { world: "from parent" } }, providers: [Inherited] })
    class ParentKernel extends Kernel {}
    @kernel({ children: [InheritServiceProvider] })
    class ChildKernel extends ParentKernel {}
    const k = new ChildKernel();
    await k.bootstrap();
    const container = k.getContainer();
    assert(container.isBound(Inherited));
    assertEquals(container.get(ConfigInterfaceResolver).get("hello.world"), "from parent");
    assertEquals(await k.call("inherit:get", {}, defaultContext), "inherited");
  });
});
