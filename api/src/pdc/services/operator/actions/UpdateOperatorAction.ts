import { handler } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { copyFromContextMiddleware, hasPermissionByScopeMiddleware } from "#/pdc/providers/middleware/index.ts";

import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/update.contract.ts";
import { alias } from "../contracts/update.schema.ts";
import { phoneComplianceHelper } from "../helpers/phoneComplianceHelper.ts";
import { OperatorRepositoryProviderInterfaceResolver } from "../interfaces/OperatorRepositoryProviderInterface.ts";

export class UpdateOperatorAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [
      copyFromContextMiddleware("call.user.operator_id", "_id"),
      ["validate", alias],
      hasPermissionByScopeMiddleware("registry.operator.update", [
        "operator.operator.update",
        "call.user.operator_id",
        "_id",
      ]),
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

  public async handle(params: ParamsInterface): Promise<ResultInterface> {
    // check phone numbers
    phoneComplianceHelper(params.contacts);

    return this.operatorRepository.update(params);
  }
}
