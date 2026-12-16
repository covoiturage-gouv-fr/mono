import { handler } from "@/ilos/common/meta.ts";
import { NotFoundException } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { enforceOperatorMiddleware, hasPermissionByScopeMiddleware } from "@/pdc/providers/middleware/middlewares.ts";
import { DexClient } from "@/pdc/services/auth/providers/DexClient.ts";
import { ReadCredentialsParams, ReadCredentialsResult } from "../dto/Credentials.ts";
import { OperatorRepository } from "../providers/OperatorRepository.ts";

export class ReadCredentialsAction extends AbstractAction {
  static readonly ilos = handler({
    service: "auth",
    method: "readCredentials",
    middlewares: [
      enforceOperatorMiddleware(),
      hasPermissionByScopeMiddleware("registry.credentials.read", [
        "operator.credentials.read",
        "call.user.operator_id",
        "operator_id",
      ]),
      ["validate", ReadCredentialsParams],
    ],
    apiRoute: {
      path: "/auth/credentials",
      method: "GET",
      successHttpCode: 200,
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

  protected override async handle(params: ReadCredentialsParams): Promise<ReadCredentialsResult> {
    if (!params.operator_id || !(await this.operatorRepository.exists(params.operator_id))) {
      throw new NotFoundException(`Operator with ID ${params.operator_id} does not exist`);
    }

    return this.dexClient.readWithMeta(params.operator_id);
  }
}
