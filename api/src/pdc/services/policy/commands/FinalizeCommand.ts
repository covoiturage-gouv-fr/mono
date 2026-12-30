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
  now?: string;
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
        signature: "--now <datetime>",
        description: "replaces the clock (default windows, latest draft), ISO 8601",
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
    const { tz, resync: sync_incentive_sum } = options;
    const context: ContextType = { channel: { service: "campaign" } };
    const params: ParamsInterface = { tz, sync_incentive_sum };
    // Hors du try : une date invalide fait échouer la commande.
    const from = castUserStringToUTC(options.from, tz);
    const to = castUserStringToUTC(options.to, tz);
    const now = castUserStringToUTC(options.now, tz);
    if (from) params.from = toISOString(from);
    if (to) params.to = toISOString(to);
    if (now) params.now = toISOString(now);

    try {
      await this.kernel.call(finalize, params, context);

      return "";
    } catch (e) {
      log.error("finalize command failed", {
        error: String((e as Error & { rpcError?: { data?: unknown } }).rpcError?.data || (e as Error).message),
      });
      throw e;
    }
  }
}
