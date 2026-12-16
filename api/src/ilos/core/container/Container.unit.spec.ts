import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { handler, type HandlerInterface, lib, middleware, provider } from "#/ilos/common/index.ts";
import { Container } from "../index.ts";

describe("Container", () => {
  it("should define a handler and call it using a generic lib()", async () => {
    class _Hello {
      static readonly ilos = lib();

      public world = "!!";
    }

    class Test implements HandlerInterface {
      static readonly ilos = handler({
        service: "test",
        method: "hello",
      });
      static readonly inject = [_Hello] as const;

      public hello: _Hello;
      public readonly middlewares = [];
      constructor(hello: _Hello) {
        this.hello = hello;
      }

      async call() {
        return this.hello.world;
      }
    }

    const container = new Container();
    const h = container.resolve(Test);
    assert.deepStrictEqual(h.hello.world, "!!");

    container.setHandler(Test);

    const hBis = await container.getHandler<null, null, string>({
      service: "test",
      method: "hello",
    })({
      method: "",
      params: null,
      context: null,
    });
    assert.deepStrictEqual(hBis, "!!");
  });

  it("should inject a provider", async () => {
    class _HelloLib {
      static readonly ilos = lib();

      public world = "yeah";
    }

    class _Hello {
      static readonly ilos = provider();
      static readonly inject = [_HelloLib] as const;

      public helloLib: _HelloLib;
      public world = "!!";
      constructor(helloLib: _HelloLib) {
        this.helloLib = helloLib;
      }
      boot() {
        this.world = this.helloLib.world;
      }
    }

    class Test implements HandlerInterface {
      static readonly ilos = handler({
        service: "test",
        method: "hello",
      });
      static readonly inject = [_Hello] as const;

      public hello: _Hello;
      public readonly middlewares = [];
      constructor(hello: _Hello) {
        this.hello = hello;
      }

      async call() {
        return this.hello.world;
      }
    }

    const container = new Container();
    const h = container.resolve(Test);
    assert.deepStrictEqual(h.hello.world, "yeah");

    container.setHandler(Test);
    const hbis = await container.getHandler<null, null, string>({
      service: "test",
      method: "hello",
    })({
      method: "",
      params: null,
      context: null,
    });
    assert.deepStrictEqual(hbis, "yeah");
  });

  it("should work without a boot provider", async () => {
    class _Hello {
      static readonly ilos = provider();

      public world = "yeah";
    }

    class Test implements HandlerInterface {
      static readonly ilos = handler({
        service: "test",
        method: "hello",
      });
      static readonly inject = [_Hello] as const;

      public hello: _Hello;
      public readonly middlewares = [];
      constructor(hello: _Hello) {
        this.hello = hello;
      }

      async call() {
        return this.hello.world;
      }
    }

    const container = new Container();
    const h = container.resolve(Test);
    assert.deepStrictEqual(h.hello.world, "yeah");

    container.setHandler(Test);

    const hbis = await container.getHandler<null, null, string>({
      service: "test",
      method: "hello",
    })({
      method: "",
      params: null,
      context: null,
    });
    assert.deepStrictEqual(hbis, "yeah");
  });
  it("resolves bindings as singletons and calls boot once after construction", () => {
    let constructed = 0;
    let booted = 0;
    class Booted {
      static readonly ilos = provider();

      public ready = false;
      constructor() {
        constructed += 1;
      }
      boot() {
        booted += 1;
        this.ready = true;
      }
    }
    class UsesBooted {
      static readonly ilos = handler({ service: "test", method: "boot" });
      static readonly inject = [Booted] as const;

      public booted: Booted;
      constructor(booted: Booted) {
        this.booted = booted;
      }
    }
    const container = new Container();
    container.bind(Booted).toSelf();
    container.bind(UsesBooted).toSelf();
    const a = container.get(UsesBooted);
    const b = container.get(UsesBooted);
    assert.strictEqual(a, b);
    assert.strictEqual(a.booted, container.get(Booted));
    assert(a.booted.ready);
    assert.deepStrictEqual(constructed, 1);
    assert.deepStrictEqual(booted, 1);
  });

  it("does not call boot on handlers or middlewares", () => {
    let booted = 0;
    class NoBootHandler {
      static readonly ilos = handler({ service: "test", method: "noboot" });

      boot() {
        booted += 1;
      }
    }
    class NoBootMiddleware {
      static readonly ilos = middleware();

      boot() {
        booted += 1;
      }
    }
    const container = new Container();
    container.get(NoBootHandler);
    container.get(NoBootMiddleware);
    assert.deepStrictEqual(booted, 0);
  });

  it("injects tokens in constructor order and aliases share the singleton", () => {
    abstract class FooResolver {
      abstract name(): string;
    }
    class Foo extends FooResolver {
      static readonly ilos = provider({ identifier: FooResolver });

      name() {
        return "foo";
      }
    }
    class Bar {
      static readonly ilos = provider();
    }
    class Ordered {
      static readonly ilos = handler({ service: "test", method: "order" });
      static readonly inject = [Bar, FooResolver] as const;

      public bar: Bar;
      public foo: FooResolver;
      constructor(bar: Bar, foo: FooResolver) {
        this.bar = bar;
        this.foo = foo;
      }
    }
    const container = new Container();
    container.bind(Foo).toSelf();
    container.bind(FooResolver).toService(Foo);
    const h = container.get(Ordered);
    assert(h.bar instanceof Bar);
    assert.deepStrictEqual(h.foo.name(), "foo");
    assert.strictEqual(h.foo, container.get(Foo));
  });

  it("looks up parent bindings and autobinds classes in the requesting container", () => {
    class Shared {
      static readonly ilos = provider();
    }
    class Local {
      static readonly ilos = provider();
    }
    const parent = new Container();
    parent.bind(Shared).toSelf();
    const child = parent.createChild();
    assert.strictEqual(child.parent, parent);
    assert.strictEqual(child.root, parent);
    assert.strictEqual(child.get(Shared), parent.get(Shared));
    const local = child.get(Local);
    assert(child.isBound(Local));
    assert(!parent.isBound(Local));
    assert(parent.get(Local) !== local);
  });

  it("resolves dependencies from the requesting container", () => {
    abstract class DepResolver {
      abstract value(): string;
    }
    class Consumer {
      static readonly ilos = provider();
      static readonly inject = [DepResolver] as const;

      public dep: DepResolver;
      constructor(dep: DepResolver) {
        this.dep = dep;
      }
    }
    const parent = new Container();
    parent.bind(Consumer).toSelf();
    const child = parent.createChild();
    child.bind(DepResolver).toConstantValue({ value: () => "child" });
    assert.deepStrictEqual(child.get(Consumer).dep.value(), "child");
  });

  it("getAll returns the bindings of the nearest container defining the identifier", () => {
    const key = Symbol.for("test:list");
    const parent = new Container();
    parent.bind(key).toConstantValue(1);
    parent.bind(key).toConstantValue(2);
    const child = parent.createChild();
    assert.deepStrictEqual(child.getAll(key), [1, 2]);
    child.bind(key).toConstantValue(3);
    assert.deepStrictEqual(child.getAll(key), [3]);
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
    assert.deepStrictEqual(child.get(key), "rebound");
    parent.unbind(key);
    assert(!child.isBound(key));
    assertThrows(() => child.get(key));
  });

  it("resolve() builds an instance without keeping the binding", () => {
    class Temp {
      static readonly ilos = provider();
    }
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
      public cfg: unknown;
      constructor(cfg: unknown = undefined) {
        this.cfg = cfg;
      }
    }
    const container = new Container();
    container.bind(factoryKey).toFactory(() => (cfg: unknown) => new Made(cfg));
    const factory = container.get<(cfg: unknown) => Made>(factoryKey);
    assert.deepStrictEqual(factory("x").cfg, "x");
    container.bind(ctorKey).to(Made);
    assert(container.get(ctorKey) instanceof Made);
  });
  it("rejects a class whose inject list is shorter than its constructor", () => {
    class Dep {}
    class Missing {
      public dep: Dep;
      constructor(dep: Dep) {
        this.dep = dep;
      }
    }
    class Partial {
      static readonly inject = [Dep] as const;
      public dep: Dep;
      public other: Dep;
      constructor(dep: Dep, other: Dep) {
        this.dep = dep;
        this.other = other;
      }
    }
    const container = new Container();
    assertThrows(() => container.get(Missing), Error, "Missing");
    assertThrows(() => container.get(Partial), Error, "Partial");
  });

  it("resolves service aliases on every call from the requesting container", () => {
    abstract class TargetResolver {}
    class TargetA extends TargetResolver {}
    class TargetB extends TargetResolver {}
    const alias = Symbol.for("test:alias");
    const parent = new Container();
    parent.bind(alias).toService(TargetResolver);
    const childA = parent.createChild();
    const childB = parent.createChild();
    childA.bind(TargetResolver).toConstantValue(new TargetA());
    childB.bind(TargetResolver).toConstantValue(new TargetB());
    assert(childA.get(alias) instanceof TargetA);
    assert(childB.get(alias) instanceof TargetB);
    assert.strictEqual(childA.get(alias), childA.get(TargetResolver));
    const rebound = new TargetB();
    childA.rebind(TargetResolver).toConstantValue(rebound);
    assert.strictEqual(childA.get(alias), rebound);
  });
  it("wraps boot errors and keeps the original as cause", () => {
    const original = new Error("boom");
    class Failing {
      static readonly ilos = provider();
      boot() {
        throw original;
      }
    }
    const error = assertThrows(
      () => new Container().get(Failing),
      Error,
      "@postConstruct error in class Failing: boom",
    );
    assert.strictEqual(error.cause, original);
  });
});
