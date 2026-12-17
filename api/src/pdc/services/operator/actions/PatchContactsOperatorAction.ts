import { type ContextType, handler } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { copyFromContextMiddleware, hasPermissionByScopeMiddleware } from "#/pdc/providers/middleware/index.ts";

import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/patchContacts.contract.ts";
import { alias } from "../contracts/patchContacts.schema.ts";
import { phoneComplianceHelper } from "../helpers/phoneComplianceHelper.ts";
import { OperatorRepositoryProviderInterfaceResolver } from "../interfaces/OperatorRepositoryProviderInterface.ts";

export class PatchContactsOperatorAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [
      copyFromContextMiddleware("call.user.operator_id", "_id"),
      ["validate", alias],
      hasPermissionByScopeMiddleware("registry.operator.patchContacts", [
        "operator.operator.patchContacts",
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

  public async handle(
    params: ParamsInterface,
    _context: ContextType,
  ): Promise<ResultInterface> {
    // check phone numbers
    phoneComplianceHelper(params.patch);

    return this.operatorRepository.patch(params._id, {
      contacts: params.patch,
    });
  }
}
