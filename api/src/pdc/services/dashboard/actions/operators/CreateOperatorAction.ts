import { handler } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "#/pdc/providers/middleware/index.ts";
import { CreateOperator } from "#/pdc/services/dashboard/dto/Operators.ts";
import { OperatorsRepositoryInterfaceResolver } from "#/pdc/services/dashboard/interfaces/OperatorsRepositoryInterface.ts";
export type ResultInterface = {
  success: boolean;
  message: string;
  id: number;
};

export class CreateOperatorAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "createOperator",
    middlewares: [
      ["validate", CreateOperator],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        registry: "registry.operator.create",
        operator: "operator.operator.create",
      }),
    ],
    apiRoute: {
      path: "/dashboard/operator",
      action: "dashboard:createOperator",
      method: "POST",
    },
  });
  static readonly inject = [OperatorsRepositoryInterfaceResolver] as const;

  private repository: OperatorsRepositoryInterfaceResolver;
  constructor(repository: OperatorsRepositoryInterfaceResolver) {
    super();
    this.repository = repository;
  }

  public override async handle(data: CreateOperator): Promise<ResultInterface> {
    return this.repository.createOperator(data);
  }
}
