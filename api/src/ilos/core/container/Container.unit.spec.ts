import { assert, assertEquals, assertStrictEquals, assertThrows } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { handler, HandlerInterface, lib, middleware, provider } from "@/ilos/common/index.ts";
import { Container } from "../index.ts";

describe("Container", () => {
  it("should define a handler and call it using a generic lib()", async () => {
    @lib()
    class _Hello {
      public world = "!!";
    }

    @handler({
      service: "test",
      method: "hello",
    })
    class Test implements HandlerInterface {
      public readonly middlewares = [];
      constructor(public hello: _Hello) {}

      async call() {
        return this.hello.world;
      }
    }

    const container = new Container();
    const h = container.resolve(Test);
    assertEquals(h.hello.world, "!!");

    container.setHandler(Test);

    const hBis = await container.getHandler<null, null, string>({
      service: "test",
      method: "hello",
    })({
      method: "",
      params: null,
      context: null,
    });
    assertEquals(hBis, "!!");
  });

  it("should inject a provider", async () => {
    @lib()
    class _HelloLib {
      public world = "yeah";
    }

    @provider()
    class _Hello {
      public world = "!!";
      constructor(public helloLib: _HelloLib) {}
      boot() {
        this.world = this.helloLib.world;
      }
    }

    @handler({
      service: "test",
      method: "hello",
    })
    class Test implements HandlerInterface {
      public readonly middlewares = [];
      constructor(public hello: _Hello) {}

      async call() {
        return this.hello.world;
      }
    }

    const container = new Container();
    const h = container.resolve(Test);
    assertEquals(h.hello.world, "yeah");

    container.setHandler(Test);
    const hbis = await container.getHandler<null, null, string>({
      service: "test",
      method: "hello",
    })({
      method: "",
      params: null,
      context: null,
    });
    assertEquals(hbis, "yeah");
  });

  it("should work without a boot provider", async () => {
    @provider()
    class _Hello {
      public world = "yeah";
    }

    @handler({
      service: "test",
      method: "hello",
    })
    class Test implements HandlerInterface {
      public readonly middlewares = [];
      constructor(public hello: _Hello) {}

      async call() {
        return this.hello.world;
      }
    }

    const container = new Container();
    const h = container.resolve(Test);
    assertEquals(h.hello.world, "yeah");

    container.setHandler(Test);

    const hbis = await container.getHandler<null, null, string>({
      service: "test",
      method: "hello",
    })({
      method: "",
      params: null,
      context: null,
    });
    assertEquals(hbis, "yeah");
  });
  it("resolves bindings as singletons and calls boot once after construction", () => {
    let constructed = 0;
    let booted = 0;
    @provider()
    class Booted {
      public ready = false;
      constructor() {
        constructed += 1;
      }
      boot() {
        booted += 1;
        this.ready = true;
      }
    }
    @handler({ service: "test", method: "boot" })
    class UsesBooted {
      constructor(public booted: Booted) {}
    }
    const container = new Container();
    container.bind(Booted).toSelf();
    container.bind(UsesBooted).toSelf();
    const a = container.get(UsesBooted);
    const b = container.get(UsesBooted);
    assertStrictEquals(a, b);
    assertStrictEquals(a.booted, container.get(Booted));
    assert(a.booted.ready);
    assertEquals(constructed, 1);
    assertEquals(booted, 1);
  });

  it("does not call boot on handlers or middlewares", () => {
    let booted = 0;
    @handler({ service: "test", method: "noboot" })
    class NoBootHandler {
      boot() {
        booted += 1;
      }
    }
    @middleware()
    class NoBootMiddleware {
      boot() {
        booted += 1;
      }
    }
    const container = new Container();
    container.get(NoBootHandler);
    container.get(NoBootMiddleware);
    assertEquals(booted, 0);
  });

  it("injects tokens in constructor order and aliases share the singleton", () => {
    abstract class FooResolver {
      abstract name(): string;
    }
    @provider({ identifier: FooResolver })
    class Foo extends FooResolver {
      name() {
        return "foo";
      }
    }
    @provider()
    class Bar {}
    @handler({ service: "test", method: "order" })
    class Ordered {
      constructor(public bar: Bar, public foo: FooResolver) {}
    }
    const container = new Container();
    container.bind(Foo).toSelf();
    container.bind(FooResolver).toService(Foo);
    const h = container.get(Ordered);
    assert(h.bar instanceof Bar);
    assertEquals(h.foo.name(), "foo");
    assertStrictEquals(h.foo, container.get(Foo));
  });

  it("looks up parent bindings and autobinds classes in the requesting container", () => {
    @provider()
    class Shared {}
    @provider()
    class Local {}
    const parent = new Container();
    parent.bind(Shared).toSelf();
    const child = parent.createChild();
    assertStrictEquals(child.parent, parent);
    assertStrictEquals(child.root, parent);
    assertStrictEquals(child.get(Shared), parent.get(Shared));
    const local = child.get(Local);
    assert(child.isBound(Local));
    assert(!parent.isBound(Local));
    assert(parent.get(Local) !== local);
  });

  it("resolves dependencies from the requesting container", () => {
    abstract class DepResolver {
      abstract value(): string;
    }
    @provider()
    class Consumer {
      constructor(public dep: DepResolver) {}
    }
    const parent = new Container();
    parent.bind(Consumer).toSelf();
    const child = parent.createChild();
    child.bind(DepResolver).toConstantValue({ value: () => "child" });
    assertEquals(child.get(Consumer).dep.value(), "child");
  });

  it("getAll returns the bindings of the nearest container defining the identifier", () => {
    const key = Symbol.for("test:list");
    const parent = new Container();
    parent.bind(key).toConstantValue(1);
    parent.bind(key).toConstantValue(2);
    const child = parent.createChild();
    assertEquals(child.getAll(key), [1, 2]);
    child.bind(key).toConstantValue(3);
    assertEquals(child.getAll(key), [3]);
    assertThrows(() => parent.get(key));
    assertThrows(() => parent.getAll(Symbol.for("test:missing")));
  });

  it("unbinds and rebinds only local bindings", () => {
    const key = Symbol.for("test:rebind");
    const parent = new Container();
    parent.bind(key).toConstantValue("parent");
    const child = parent.createChild();
    assertThrows(() => child.unbind(key));
    assertThrows(() => child.rebind(key));
    parent.rebind(key).toConstantValue("rebound");
    assertEquals(child.get(key), "rebound");
    parent.unbind(key);
    assert(!child.isBound(key));
    assertThrows(() => child.get(key));
  });

  it("resolve() builds an instance without keeping the binding", () => {
    @provider()
    class Temp {}
    const container = new Container();
    const a = container.resolve(Temp);
    assert(a instanceof Temp);
    assert(!container.isBound(Temp));
    assert(container.resolve(Temp) !== a);
  });

  it("binds factories and constructors", () => {
    const factoryKey = Symbol.for("test:factory");
    const ctorKey = Symbol.for("test:ctor");
    class Made {
      constructor(public cfg: unknown) {}
    }
    const container = new Container();
    container.bind(factoryKey).toFactory(() => (cfg: unknown) => new Made(cfg));
    const factory = container.get<(cfg: unknown) => Made>(factoryKey);
    assertEquals(factory("x").cfg, "x");
    container.bind(ctorKey).to(Made);
    assert(container.get(ctorKey) instanceof Made);
  });
});
