import { handler } from "#/ilos/common/meta.ts";
import { type ContextType, NotFoundException } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { enforceOperatorMiddleware, hasPermissionByScopeMiddleware } from "#/pdc/providers/middleware/middlewares.ts";
import { credentialsActor } from "../helpers/credentialsAudit.ts";
import { DexClient } from "#/pdc/services/auth/providers/DexClient.ts";
import { DeleteCredentialsParams, type DeleteCredentialsResult } from "../dto/Credentials.ts";
import { OperatorRepository } from "../providers/OperatorRepository.ts";

export class DeleteCredentialsAction extends AbstractAction {
  static readonly ilos = handler({
    service: "auth",
    method: "deleteCredentials",
    middlewares: [
      enforceOperatorMiddleware(),
      hasPermissionByScopeMiddleware("registry.credentials.delete", [
        "operator.credentials.delete",
        "call.user.operator_id",
        "operator_id",
      ]),
      ["validate", DeleteCredentialsParams],
    ],
    apiRoute: {
      path: "/auth/credentials",
      method: "DELETE",
      successHttpCode: 204,
    },
  });
  static readonly inject = [DexClient, OperatorRepository] as const;

  private dexClient: DexClient;
  private operatorRepository: OperatorRepository;
  constructor(dexClient: DexClient, operatorRepository: OperatorRepository) {
    super();
    this.dexClient = dexClient;
    this.operatorRepository = operatorRepository;
  }

  protected override async handle(
    params: DeleteCredentialsParams,
    context: ContextType,
  ): Promise<DeleteCredentialsResult> {
    if (!params.operator_id || !(await this.operatorRepository.exists(params.operator_id))) {
      throw new NotFoundException(`Operator with ID ${params.operator_id} does not exist`);
    }

    return this.dexClient.deleteByOperator(params.operator_id, params.token_id, {
      actor: credentialsActor(context),
      reason: "user",
    });
  }
}
