import { handler } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { hasPermissionMiddleware } from "@/pdc/providers/middleware/index.ts";

import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/findbyuuid.contract.ts";
import { alias } from "../contracts/findbyuuid.schema.ts";
import { OperatorRepositoryProviderInterfaceResolver } from "../interfaces/OperatorRepositoryProviderInterface.ts";

export class FindByUuidOperatorAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [hasPermissionMiddleware("common.operator.find"), [
      "validate",
      alias,
    ]],
  });
  static readonly inject = [OperatorRepositoryProviderInterfaceResolver] as const;

  private operatorRepository: OperatorRepositoryProviderInterfaceResolver;
  constructor(
    operatorRepository: OperatorRepositoryProviderInterfaceResolver,
  ) {
    super();
    this.operatorRepository = operatorRepository;
  }

  public async handle(params: ParamsInterface): Promise<ResultInterface> {
    return this.operatorRepository.findByUuid(params.uuid);
  }
}
