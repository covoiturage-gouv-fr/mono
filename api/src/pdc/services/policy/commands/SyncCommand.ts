import { command, type CommandInterface, type ResultType } from "../../../../ilos/common/index.ts";
import { taggedLogger } from "#/lib/logger/tagged.ts";
import { PolicyRepositoryProviderInterfaceResolver } from "../interfaces/index.ts";

const log = taggedLogger("[campaign]", { maxLength: 512 });

export class SyncCommand implements CommandInterface {
  static readonly ilos = command({
    signature: "campaign:sync",
    description: "Sync incentive sum and status for all campaigns",
  });
  static readonly inject = [PolicyRepositoryProviderInterfaceResolver] as const;

  protected policyRepository: PolicyRepositoryProviderInterfaceResolver;
  constructor(
    policyRepository: PolicyRepositoryProviderInterfaceResolver,
  ) {
    this.policyRepository = policyRepository;
  }

  public async call(): Promise<ResultType> {
    // sync status
    log.info("sync statuses");
    await this.policyRepository.updateAllCampaignStatuses();

    // sync incentive sum
    log.info("sync incentive_sum");
    for (const campaign_id of await this.policyRepository.listApplicablePoliciesId()) {
      await this.policyRepository.syncIncentiveSum(campaign_id);
    }
  }
}
