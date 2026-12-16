import { command, type CommandInterface, KernelInterfaceResolver, type ResultType } from "@/ilos/common/index.ts";
import { handlerConfig, signature as handlerSignature } from "../contracts/stats.contract.ts";

export class StatsCommand implements CommandInterface {
  static readonly ilos = command({
    signature: "campaign:stats",
  });
  static readonly inject = [KernelInterfaceResolver] as const;

  protected kernel: KernelInterfaceResolver;
  constructor(kernel: KernelInterfaceResolver) {
    this.kernel = kernel;
  }

  public async call(): Promise<ResultType> {
    await this.kernel.call(handlerSignature, {}, {
      channel: { service: handlerConfig.service },
    });
  }
}
