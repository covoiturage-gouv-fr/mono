import { command, CommandInterface, KernelInterfaceResolver, ResultType } from "@/ilos/common/index.ts";
import { handlerConfig, signature as handlerSignature } from "../contracts/stats.contract.ts";

export class StatsCommand implements CommandInterface {
  static readonly ilos = command({
    signature: "campaign:stats",
  });
  static readonly inject = [KernelInterfaceResolver] as const;

  constructor(protected kernel: KernelInterfaceResolver) {}

  public async call(): Promise<ResultType> {
    await this.kernel.call(handlerSignature, {}, {
      channel: { service: handlerConfig.service },
    });
  }
}
