import { handler } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { internalOnlyMiddlewares } from "#/pdc/providers/middleware/index.ts";
import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/syncIncentiveSum.contract.ts";
import { alias } from "../contracts/syncIncentiveSum.schema.ts";
import { PolicyRepositoryProviderInterfaceResolver } from "../interfaces/index.ts";

export class syncIncentiveSumAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [...internalOnlyMiddlewares(handlerConfig.service), [
      "validate",
      alias,
    ]],
  });
  static readonly inject = [PolicyRepositoryProviderInterfaceResolver] as const;

  private policyRepository: PolicyRepositoryProviderInterfaceResolver;
  constructor(
    policyRepository: PolicyRepositoryProviderInterfaceResolver,
  ) {
    super();
    this.policyRepository = policyRepository;
  }

  public async handle(params: ParamsInterface): Promise<ResultInterface> {
    let list: number[] = [];

    if ("campaigns" in params && params.campaigns!.length) {
      list = [...params.campaigns!];
    } else {
      list = await this.policyRepository.listApplicablePoliciesId();
    }

    for (const campaign_id of list) {
      await this.policyRepository.syncIncentiveSum(campaign_id);
    }
  }
}
