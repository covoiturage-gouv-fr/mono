import {
  command,
  type CommandInterface,
  type ContextType,
  KernelInterfaceResolver,
  type ResultType,
} from "../../../../ilos/common/index.ts";
import { taggedLogger } from "#/lib/logger/tagged.ts";
import type { Timezone } from "../../../providers/validator/index.ts";
import { type ParamsInterface, signature as finalize } from "../contracts/finalize.contract.ts";
import { castUserStringToUTC, toISOString } from "../helpers/index.ts";

const log = taggedLogger("[campaign]", { maxLength: 512 });

interface CommandOptions {
  from: string;
  to: string;
  tz: Timezone;
  resync: boolean;
  clear: boolean;
}

export class FinalizeCommand implements CommandInterface {
  static readonly ilos = command({
    signature: "campaign:finalize",
    description: "Finalize stateful campaign rules",
    options: [
      {
        signature: "-f, --from <from>",
        description: "from date <YYYY-MM-DD>",
      },
      {
        signature: "-t, --to <to>",
        description: "to date <YYYY-MM-DD>",
      },
      {
        signature: "--tz <tz>",
        description: "timezone",
        default: "Europe/Paris",
      },
      {
        signature: "--resync",
        description: "resync the max_amount_restriction keys to incentive_sum",
        default: false,
      },
    ],
  });
  static readonly inject = [KernelInterfaceResolver] as const;

  protected kernel: KernelInterfaceResolver;
  constructor(kernel: KernelInterfaceResolver) {
    this.kernel = kernel;
  }

  public async call(options: CommandOptions): Promise<ResultType> {
    try {
      const { tz, resync: sync_incentive_sum } = options;
      const context: ContextType = { channel: { service: "campaign" } };
      const params: ParamsInterface = { tz, sync_incentive_sum };

      if ("from" in options && options.from) {
        const from = castUserStringToUTC(options.from, tz);
        if (from) params.from = toISOString(from);
      }

      if ("to" in options && options.to) {
        const to = castUserStringToUTC(options.to, tz);
        if (to) params.to = toISOString(to);
      }

      await this.kernel.call(finalize, params, context);

      return "";
    } catch (e) {
      log.error("finalize command failed", { error: String((e as Error & { rpcError?: { data?: unknown } }).rpcError?.data || (e as Error).message) });
    }
  }
}
