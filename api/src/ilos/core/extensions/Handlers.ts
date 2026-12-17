import {
  extension,
  HandlerInterface,
  NewableType,
  RegisterHookInterface,
  ServiceContainerInterface,
} from "@/ilos/common/index.ts";

import { Middlewares } from "./Middlewares.ts";

export class Handlers implements RegisterHookInterface {
  static readonly ilos = extension({
    name: "handlers",
    require: [Middlewares],
  });

  constructor(protected readonly handlers: NewableType<HandlerInterface>[]) {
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
