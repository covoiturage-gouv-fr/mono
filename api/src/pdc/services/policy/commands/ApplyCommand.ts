import {
  command,
  type CommandInterface,
  type ContextType,
  KernelInterfaceResolver,
  type ResultType,
} from "#/ilos/common/index.ts";
import { write } from "#/lib/file/index.ts";
import { taggedLogger } from "#/lib/logger/tagged.ts";
import { get } from "#/lib/object/index.ts";
import { CampaignRepository } from "#/pdc/providers/campaign/repositories/CampaignRepository.ts";
import type { Timezone } from "#/pdc/providers/validator/index.ts";
import { signature as apply } from "../contracts/apply.contract.ts";
import { castUserStringToUTC, subDaysTz, today, toISOString } from "../helpers/index.ts";
import { PolicyRepositoryProviderInterfaceResolver } from "../interfaces/index.ts";
import { toCsv } from "../simulation/csv.ts";
import { SimulationService } from "../simulation/SimulationService.ts";

const log = taggedLogger("[campaign]", { maxLength: 512 });

interface CommandOptions {
  campaigns: number[];
  from: string;
  to: string;
  tz: Timezone;
  override: boolean;
  dryRun: boolean;
  out?: string;
  perimeter?: string;
  now?: string;
}

export class ApplyCommand implements CommandInterface {
  static readonly ilos = command({
    signature: "campaign:apply",
    description: "Apply stateless campaign rules",
    options: [
      {
        signature: "-c, --campaigns <campaigns>",
        description: "list of campaign_id",
        default: [],
        coerce(s: string): number[] {
          return s
            .split(",")
            .map((i: string): number => parseInt(i, 10))
            .filter((i: number): boolean => !!i);
        },
      },
      {
        signature: "-f, --from <from>",
        description: "from date <YYYY-MM-DD>",
      },
      {
        signature: "-t, --to <to>",
        description: "to date <YYYY-MM-DD>",
      },
      {
        signature: "--now <datetime>",
        description: "replaces the clock (default window, campaign statuses), ISO 8601",
      },
      {
        signature: "--tz <tz>",
        description: "timezone",
        default: "Europe/Paris",
      },
      {
        signature: "--override",
        description: "override existing incentives",
        default: false,
      },
      {
        signature: "--dry-run",
        description:
          "simulate apply --override then finalize in memory, write nothing in database (needs -c and --out)",
        default: false,
      },
      {
        signature: "--out <file>",
        description: "dry-run: CSV file, one line per trip, amounts in cents",
      },
      {
        signature: "--perimeter <codes>",
        description: "dry-run: replaces the territory perimeter, <type:code,...> as territory:perimeter (ex. reg:76)",
      },
    ],
  });
  static readonly inject = [
    KernelInterfaceResolver,
    PolicyRepositoryProviderInterfaceResolver,
    CampaignRepository,
    SimulationService,
  ] as const;

  protected kernel: KernelInterfaceResolver;
  private policyRepository: PolicyRepositoryProviderInterfaceResolver;
  private campaignRepository: CampaignRepository;
  private simulation: SimulationService;
  constructor(
    kernel: KernelInterfaceResolver,
    policyRepository: PolicyRepositoryProviderInterfaceResolver,
    campaignRepository: CampaignRepository,
    simulation: SimulationService,
  ) {
    this.kernel = kernel;
    this.policyRepository = policyRepository;
    this.campaignRepository = campaignRepository;
    this.simulation = simulation;
  }

  public async call(options: CommandOptions): Promise<ResultType> {
    const { tz, override } = options;
    // Hors du try : une date invalide fait échouer la commande.
    const now = castUserStringToUTC(options.now, tz);
    const from = castUserStringToUTC(options.from, tz) ?? subDaysTz(today(tz, now), 7);
    const to = castUserStringToUTC(options.to, tz) ?? today(tz, now);
    try {
      if (options.dryRun) {
        return await this.dryRun(options, from, to);
      }
      if (options.perimeter || options.out) {
        throw new Error("--perimeter and --out require --dry-run");
      }
      if (from >= to) {
        throw new Error("from must be before to");
      }

      // update all campaign statuses
      await this.policyRepository.updateAllCampaignStatuses(now);

      // list campaigns
      const campaigns = options.campaigns.length
        ? options.campaigns
        : (await this.campaignRepository.findApplicableByRange(from, to));

      const failed: number[] = [];
      for (const policy_id of campaigns) {
        const context: ContextType = { channel: { service: "campaign" } };

        // configure params to pass schema validation
        const params: { policy_id: number } & Partial<CommandOptions> = {
          policy_id,
          tz,
          override,
        };

        if (from) params.from = toISOString(from);
        if (to) params.to = toISOString(to);

        // warn the user if 'override' and 'to' are used together
        // as the processed finalized incentives might affect the result
        // of further incentives.
        if (params.override && params.to) {
          log.warn("apply override with to date, reprocess and finalize further incentives", { policy_id });
        }

        // call the action
        try {
          await this.kernel.call(apply, params, context);
        } catch (e) {
          failed.push(policy_id);
          const message = Error.isError(e) ? e.message : "Unknown error";
          log.error("apply failed", {
            policy_id,
            from: params.from,
            to: params.to,
            override: params.override,
            error: message,
          });
        }
      }

      if (failed.length) {
        throw new Error(
          `apply failed for ${failed.length} of ${campaigns.length} campaigns (policy_id: ${failed.join(", ")})`,
        );
      }

      return "";
    } catch (e) {
      const message = Error.isError(e) ? e.message : "Unknown error";
      log.error("apply command failed", { error: String(get(e, "rpcError.data", message)) });
      throw e;
    }
  }

  private async dryRun(options: CommandOptions, from: Date, to: Date): Promise<string> {
    if (options.campaigns.length !== 1 || !options.out) {
      throw new Error("--dry-run needs exactly one campaign (-c) and --out <file>");
    }

    const rows = await this.simulation.simulate({
      policy_id: options.campaigns[0],
      from,
      to,
      perimeter: options.perimeter,
    });
    await write(options.out, toCsv(rows), { mode: 0o600 });
    log.info("dry-run written", { policy_id: options.campaigns[0], out: options.out, trips: rows.length });
    return "";
  }
}
