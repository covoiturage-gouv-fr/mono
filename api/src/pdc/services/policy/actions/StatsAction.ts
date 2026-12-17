import { handler } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { internalOnlyMiddlewares } from "@/pdc/providers/middleware/index.ts";
import { handlerConfig } from "../contracts/stats.contract.ts";
import { IncentiveRepositoryProviderInterfaceResolver } from "../interfaces/index.ts";

export class StatsAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [...internalOnlyMiddlewares(handlerConfig.service)],
  });
  static readonly inject = [IncentiveRepositoryProviderInterfaceResolver] as const;

  constructor(
    private incentiveRepository: IncentiveRepositoryProviderInterfaceResolver,
  ) {
    super();
  }

  public async handle(): Promise<void> {
    await this.incentiveRepository.updateIncentiveSum();
  }
}
