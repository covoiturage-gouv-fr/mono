import {
  command,
  type CommandInterface,
  type HandlerConfigType,
  KernelInterfaceResolver,
} from "#/ilos/common/index.ts";
import { handlerListIdentifier } from "#/ilos/core/constants.ts";
import { logger } from "#/lib/logger/index.ts";

export class ListCommand implements CommandInterface {
  static readonly ilos = command({
    signature: "list",
    description: "List all actions",
  });
  static readonly inject = [KernelInterfaceResolver] as const;

  protected kernel: KernelInterfaceResolver;
  constructor(
    kernel: KernelInterfaceResolver,
  ) {
    this.kernel = kernel;
  }

  public async call(): Promise<void> {
    const container = this.kernel.getContainer().root;
    const actions = await container.getAllAsync<HandlerConfigType>(handlerListIdentifier);
    for (const action of actions) {
      logger.info(`${action.service} - ${action.method}`);
    }
  }
}
