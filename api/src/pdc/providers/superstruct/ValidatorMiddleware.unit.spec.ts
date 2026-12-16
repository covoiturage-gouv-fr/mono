import assert from "node:assert/strict";
import { before, describe, it } from "node:test";
import { assertRejects } from "@/lib/test/assert.ts";
import { handler, kernel as kernelDecorator, serviceProvider } from "@/ilos/common/meta.ts";
import { Exception } from "@/ilos/common/index.ts";
import { Action as AbstractAction, ServiceProvider as AbstractServiceProvider } from "@/ilos/core/index.ts";
import { Kernel as AbstractKernel } from "@/ilos/framework/index.ts";
import { ValidatorMiddleware } from "@/pdc/providers/superstruct/ValidatorMiddleware.ts";
import * as superstruct from "dep:superstruct";

describe("Validator Middleware v2", () => {
  const Test = superstruct.object({
    id: superstruct.number(),
    name: superstruct.string(),
  });

  class ActionA extends AbstractAction {
    static readonly ilos = handler({
      service: "test",
      method: "testA",
      middlewares: [["validate", Test]],
    });

    protected override async handle(): Promise<string> {
      return "ok";
    }
  }

  class ActionB extends AbstractAction {
    static readonly ilos = handler({
      service: "test",
      method: "testB",
      middlewares: [["validate", {}]],
    });

    protected override async handle(): Promise<string> {
      return "ok";
    }
  }

  class ServiceProvider extends AbstractServiceProvider {
    static readonly ilos = serviceProvider({
      middlewares: [[
        "validate",
        ValidatorMiddleware,
      ]],
      handlers: [
        ActionA,
        ActionB,
      ],
    });
  }

  class Kernel extends AbstractKernel {
    static override readonly ilos = kernelDecorator({
      children: [ServiceProvider],
    });
  }

  const kernel = new Kernel();
  before(async () => {
    await kernel.bootstrap();
  });

  it("should pass if everything ok", async () => {
    const response = await kernel.call("test:testA", { id: 1, name: "toto" }, { channel: { service: "test" } });
    assert(response, "ok");
  });

  it("should raise error if validation error", async () => {
    const err = await assertRejects<Exception>(
      async () => await kernel.call("test:testA", { id: 1, name: 1 }, { channel: { service: "test" } }),
      Exception,
    );
    assert.deepStrictEqual(err.rpcError?.data, [
      "name : Expected a string, but received: 1",
    ]);
  });

  it("should raise error if validation middleware is not properly configured", async () => {
    const err = await assertRejects<Exception>(
      async () => await kernel.call("test:testB", { id: 1, name: "toto" }, { channel: { service: "test" } }),
      Exception,
    );
    assert.deepStrictEqual(err.rpcError?.data, "Validator has not been properly configured : {}");
  });
});
