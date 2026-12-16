import { handler } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { contentBlacklistMiddleware, hasPermissionMiddleware } from "@/pdc/providers/middleware/index.ts";

import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/list.contract.ts";
import { OperatorRepositoryProviderInterfaceResolver } from "../interfaces/OperatorRepositoryProviderInterface.ts";

export class ListOperatorAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [
      hasPermissionMiddleware("common.operator.list"),
      contentBlacklistMiddleware("data.*.contacts", "data.*.bank"),
    ],
  });
  static readonly inject = [OperatorRepositoryProviderInterfaceResolver] as const;

  private operatorRepository: OperatorRepositoryProviderInterfaceResolver;
  constructor(
    operatorRepository: OperatorRepositoryProviderInterfaceResolver,
  ) {
    super();
    this.operatorRepository = operatorRepository;
  }

  public async handle(_params: ParamsInterface): Promise<ResultInterface> {
    return this.operatorRepository.all();
  }
}
