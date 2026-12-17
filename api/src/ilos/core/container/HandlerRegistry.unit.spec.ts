import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertObjectMatch } from "#/lib/test/assert.ts";
import type { NextFunction } from "#/ilos/common/index.ts";
import { type ContextType, handler, middleware, type ParamsType } from "#/ilos/common/index.ts";
import { Action } from "../foundation/Action.ts";
import { Container } from "../index.ts";
import { HandlerRegistry } from "./HandlerRegistry.ts";

describe("HandlerRegistry", () => {
  const defaultCallOptions = {
    method: "",
    params: null,
    context: null,
  };

  it("works", async () => {
    class HelloLocal extends Action {
      static readonly ilos = handler({
        service: "hello",
        method: "world",
      });

      async call() {
        return "HelloLocal";
      }
    }

    class HelloLocalStar extends Action {
      static readonly ilos = handler({
        service: "hello",
        method: "*",
      });

      async call() {
        return "HelloLocalStar";
      }
    }

    class HelloRemote extends Action {
      static readonly ilos = handler({
        service: "hello",
        method: "world",
        local: false,
      });

      async call() {
        return "HelloRemote";
      }
    }

    class HelloRemoteStar extends Action {
      static readonly ilos = handler({
        service: "hello",
        method: "*",
        local: false,
      });

      async call() {
        return "HelloRemoteStar";
      }
    }

    const container = new Container();
    const handlerRegistry = new HandlerRegistry(container);

    handlerRegistry.set(HelloLocal);
    handlerRegistry.set(HelloLocalStar);
    handlerRegistry.set(HelloRemote);
    handlerRegistry.set(HelloRemoteStar);

    const hr1 = handlerRegistry.get<null, null>({
      service: "hello",
      method: "world",
      local: true,
    });
    assert(hr1);
    assert(await hr1(defaultCallOptions) === "HelloLocal");

    const hr3 = handlerRegistry.get<null, null>({
      service: "hello",
      method: "*",
      local: true,
    });
    assert(hr3);
    assert(await hr3(defaultCallOptions) === "HelloLocalStar");

    const hr4 = handlerRegistry.get<null, null>({
      service: "hello",
      method: "notExisting",
      local: true,
    });
    assert(hr4);
    assert(await hr4(defaultCallOptions) === "HelloLocalStar");

    const hr5 = handlerRegistry.get<null, null>({
      service: "hello",
      method: "world",
      local: false,
    });
    assert(hr5);
    assert(await hr5(defaultCallOptions) === "HelloRemote");

    const hr6 = handlerRegistry.get<null, null>({
      service: "hello",
      method: "world",
      local: false,
    });
    assert(hr6);
    assert(await hr6(defaultCallOptions) === "HelloRemote");

    const hr7 = handlerRegistry.get<null, null>({
      service: "hello",
      method: "*",
      local: false,
    });
    assert(hr7);
    assert(await hr7(defaultCallOptions) === "HelloRemoteStar");

    const hr8 = handlerRegistry.get<null, null>({
      service: "hello",
      method: "notExisting",
      local: false,
    });
    assert(hr8);
    assert(await hr8(defaultCallOptions) === "HelloRemoteStar");
  });

  it("fallback to remote", async () => {
    class HelloRemote extends Action {
      static readonly ilos = handler({
        service: "hello",
        method: "world",
        local: false,
      });

      async call() {
        return "HelloRemote";
      }
    }

    class HelloRemoteStar extends Action {
      static readonly ilos = handler({
        service: "hello",
        method: "*",
        local: false,
      });

      async call() {
        return "HelloRemoteStar";
      }
    }

    const container = new Container();
    const handlerRegistry = new HandlerRegistry(container);

    handlerRegistry.set(HelloRemote);
    handlerRegistry.set(HelloRemoteStar);

    const hr1 = handlerRegistry.get<null, null>({
      service: "hello",
      method: "world",
      local: true,
    });
    assert(hr1);
    assert(await hr1(defaultCallOptions) === "HelloRemote");

    const hr2 = handlerRegistry.get<null, null>({
      service: "hello",
      method: "truc",
      local: true,
    });
    assert(hr2);
    assert(await hr2(defaultCallOptions) === "HelloRemoteStar");
  });

  it("fallback to sync", async () => {
    class HelloLocal extends Action {
      static readonly ilos = handler({
        service: "hello",
        method: "world",
      });

      async call() {
        return "HelloLocal";
      }
    }

    class HelloRemoteStar extends Action {
      static readonly ilos = handler({
        service: "hello",
        method: "*",
        local: false,
      });

      async call() {
        return "HelloRemoteStar";
      }
    }

    const container = new Container();
    const handlerRegistry = new HandlerRegistry(container);

    handlerRegistry.set(HelloLocal);
    handlerRegistry.set(HelloRemoteStar);

    const hr1 = handlerRegistry.get<null, null>({
      service: "hello",
      method: "world",
      local: true,
    });
    assert(hr1);
    assert(await hr1(defaultCallOptions) === "HelloLocal");

    const hr2 = handlerRegistry.get<null, null>({
      service: "hello",
      method: "truc",
      local: true,
    });
    assert(hr2);
    assert(await hr2(defaultCallOptions) === "HelloRemoteStar");

    const hr3 = handlerRegistry.get<null, null>({
      service: "hello",
      method: "world",
      local: false,
    });
    assert(hr3);
    assert(await hr3(defaultCallOptions) === "HelloRemoteStar");
  });
  it("builds the middleware chain declared on each handler", async () => {
    const trace: string[] = [];
    class Tag {
      static readonly ilos = middleware();

      process(params: ParamsType, context: ContextType, next: NextFunction, options: string) {
        trace.push(`tag:${options}`);
        return next(params, context);
      }
    }
    class Wrap {
      static readonly ilos = middleware();

      process(params: ParamsType, context: ContextType, next: NextFunction) {
        trace.push("wrap");
        return next(params, context);
      }
    }
    class Chained extends Action {
      static readonly ilos = handler({
        service: "chain",
        method: "run",
        middlewares: [["tag", "a"], "wrap", ["tag", "b"]],
      });

      override async call() {
        trace.push("handler");
        return "done";
      }
    }
    class Bare extends Action {
      static readonly ilos = handler({ service: "chain", method: "bare" });

      override async call() {
        trace.push("bare");
        return "bare";
      }
    }
    const container = new Container();
    container.bind("tag").to(Tag);
    container.bind("wrap").to(Wrap);
    const handlerRegistry = new HandlerRegistry(container);
    handlerRegistry.set(Chained);
    handlerRegistry.set(Bare);
    const chained = handlerRegistry.get({ signature: "chain:run" });
    assert(chained);
    assert.deepStrictEqual(await chained({ ...defaultCallOptions, context: { channel: { service: "test" } } }), "done");
    assert.deepStrictEqual(trace, ["tag:a", "wrap", "tag:b", "handler"]);
    trace.length = 0;
    const bare = handlerRegistry.get({ signature: "chain:bare" });
    assert(bare);
    assert.deepStrictEqual(await bare({ ...defaultCallOptions, context: { channel: { service: "test" } } }), "bare");
    assert.deepStrictEqual(trace, ["bare"]);
  });

  it("applies handler defaults and exposes the config", () => {
    const apiRoute = { method: "GET" as const, path: "/defaults", successHttpCode: 200 };
    class Defaults extends Action {
      static readonly ilos = handler({ service: "defaults", apiRoute });
    }
    const container = new Container();
    const handlerRegistry = new HandlerRegistry(container);
    handlerRegistry.set(Defaults);
    const [config] = handlerRegistry.all();
    assertObjectMatch(config, {
      service: "defaults",
      method: "*",
      version: "latest",
      local: true,
      apiRoute,
    });
    assert(handlerRegistry.get({ signature: "defaults@latest:anything" }));
  });
});
