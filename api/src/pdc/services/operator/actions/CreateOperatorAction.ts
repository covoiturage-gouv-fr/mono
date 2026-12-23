import { handler } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { hasPermissionMiddleware } from "@/pdc/providers/middleware/index.ts";

import { handlerConfig, ParamsInterface, ResultInterface } from "../contracts/create.contract.ts";
import { alias } from "../contracts/create.schema.ts";
import { phoneComplianceHelper } from "../helpers/phoneComplianceHelper.ts";
import { OperatorRepositoryProviderInterfaceResolver } from "../interfaces/OperatorRepositoryProviderInterface.ts";

export class CreateOperatorAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [hasPermissionMiddleware("registry.operator.create"), [
      "validate",
      alias,
    ]],
  });
  static readonly inject = [OperatorRepositoryProviderInterfaceResolver] as const;

  constructor(
    private operatorRepository: OperatorRepositoryProviderInterfaceResolver,
  ) {
    super();
  }

  public async handle(params: ParamsInterface): Promise<ResultInterface> {
    // check phone numbers
    phoneComplianceHelper(params.contacts);

    return this.operatorRepository.create(params);
  }
}
