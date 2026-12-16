import {
  extension,
  type HandlerInterface,
  type NewableType,
  type RegisterHookInterface,
  type ServiceContainerInterface,
} from "@/ilos/common/index.ts";

import { Middlewares } from "./Middlewares.ts";

export class Handlers implements RegisterHookInterface {
  static readonly ilos = extension({
    name: "handlers",
    require: [Middlewares],
  });

  protected readonly handlers: NewableType<HandlerInterface>[];
  constructor(handlers: NewableType<HandlerInterface>[]) {
    this.handlers = handlers;
    //
  }

  public async register(
    serviceContainer: ServiceContainerInterface,
  ): Promise<void> {
    for (const handler of this.handlers) {
      serviceContainer.getContainer().setHandler(handler);
      serviceContainer.registerHooks(handler.prototype, handler);
    }
  }
}
