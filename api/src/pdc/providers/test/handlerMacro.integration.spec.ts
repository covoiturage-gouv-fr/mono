import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import {
  type ContextType,
  handler as handlerDecorator,
  serviceProvider as serviceProviderDecorator,
} from "@/ilos/common/index.ts";
import { Action as AbstractAction, ServiceProvider as AbstractServiceProvider } from "@/ilos/core/index.ts";
import { makeKernelBeforeAfter } from "@/pdc/providers/test/helpers.ts";
import { assertErrorHandler, assertSuccessHandler, type KernelContext } from "@/pdc/providers/test/index.ts";

describe("handler macro", () => {
  const handlerConfig = {
    service: "test",
    method: "hello",
  } as const;
  type ParamsInterface = string;
  type ResultInterface = string;

  class CustomError extends Error {
    constructor(message: string) {
      super(`custom:${message}`);
    }
  }

  class Action extends AbstractAction {
    static readonly ilos = handlerDecorator(handlerConfig);

    override async handle(
      params: ParamsInterface,
      _context: ContextType,
    ): Promise<ResultInterface> {
      if (params === "error") {
        throw new CustomError("test");
      }
      return `hello ${params}`;
    }
  }

  class ServiceProvider extends AbstractServiceProvider {
    static readonly ilos = serviceProviderDecorator({
      handlers: [Action],
    });
  }

  const { before, after } = makeKernelBeforeAfter(ServiceProvider);
  let context: KernelContext;

  beforeAll(async () => {
    context = await before();
  });

  afterAll(async () => {
    await after(context);
  });
  it("Success", async () => {
    await assertSuccessHandler(context, handlerConfig, "toto", "hello toto");
  });

  it("Error", async () => {
    await assertErrorHandler(context, handlerConfig, "error", "custom:test");
  });
});
