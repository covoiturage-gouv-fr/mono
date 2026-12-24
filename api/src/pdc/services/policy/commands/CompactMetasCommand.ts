import { coerceInt } from "#/ilos/cli/index.ts";
import { command, type CommandInterface, type ResultType } from "../../../../ilos/common/index.ts";
import { taggedLogger } from "#/lib/logger/tagged.ts";
import { MetadataCompactionProvider } from "../providers/MetadataCompactionProvider.ts";

const log = taggedLogger("[campaign]", { maxLength: 512 });

interface CommandOptions {
  before?: string;
  horizonDays: number;
  policy?: number;
  dryRun: boolean;
}

export class CompactMetasCommand implements CommandInterface {
  static readonly ilos = command({
    signature: "campaign:compact-metas",
    description: "Compact superseded rows of policy_metas older than the horizon",
    options: [
      {
        signature: "--before <before>",
        description: "only rows with datetime before this date <YYYY-MM-DD>",
      },
      {
        signature: "--horizon-days <days>",
        description: "only rows older than N days (ignored with --before)",
        default: 62,
        coerce: coerceInt,
      },
      {
        signature: "--policy <policy>",
        description: "only this campaign id",
        coerce: coerceInt,
      },
      {
        signature: "--dry-run",
        description: "count the rows to delete without deleting",
        default: false,
      },
    ],
  });
  static readonly inject = [MetadataCompactionProvider] as const;

  protected compaction: MetadataCompactionProvider;
  constructor(compaction: MetadataCompactionProvider) {
    this.compaction = compaction;
  }

  public async call(options: CommandOptions): Promise<ResultType> {
    if (options.policy !== undefined && !(options.policy >= 1)) throw new Error("--policy expects an id >= 1");
    if (!(options.horizonDays >= 1)) throw new Error("--horizon-days expects a number >= 1");
    const before = options.before ?? this.horizonDate(options.horizonDays);
    if (!/^\d{4}-\d{2}-\d{2}$/.test(before)) throw new Error("--before expects YYYY-MM-DD");

    const policyIds = options.policy !== undefined ? [options.policy] : await this.compaction.listPolicyIds();
    let total = 0;
    for (const policyId of policyIds) {
      const n = await this.compaction.compact(policyId, before, { dryRun: options.dryRun });
      log.info(`${options.dryRun ? "would delete" : "deleted"} ${n} metas`, { policy_id: policyId, before });
      total += n;
    }
    log.info(`${options.dryRun ? "would delete" : "deleted"} ${total} metas in total`, { before });
  }

  private horizonDate(days: number): string {
    return new Date(Date.now() - days * 86_400_000).toISOString().slice(0, 10);
  }
}
