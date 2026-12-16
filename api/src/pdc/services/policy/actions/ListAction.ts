import { type ContextType, handler, KernelInterfaceResolver } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import { assertCallerHasScope } from "#/pdc/providers/middleware/Scopes/assertCallerHasScope.ts";
import { copyFromContextMiddleware, hasPermissionMiddleware } from "#/pdc/providers/middleware/index.ts";
import {
  type ParamsInterface as OperatorParamsInterface,
  type ResultInterface as OperatorResultInterface,
  signature as operatorFindSignature,
} from "../../operator/contracts/find.contract.ts";
import {
  handlerConfig,
  type ParamsInterface,
  type ResultInterface,
  type SingleResultInterface,
} from "../contracts/list.contract.ts";
import { alias } from "../contracts/list.schema.ts";
import { Policy } from "../engine/entities/Policy.ts";
import type { SerializedPolicyInterface } from "../interfaces/engine/PolicyInterface.ts";
import { PolicyRepositoryProviderInterfaceResolver } from "../interfaces/index.ts";

const log = taggedLogger("[campaign]");

export class ListAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [
      hasPermissionMiddleware("common.policy.list"),
      copyFromContextMiddleware("call.user.territory_id", "territory_id"),
      copyFromContextMiddleware(`call.user.operator_id`, "operator_id"),
      ["validate", alias],
    ],
    apiRoute: {
      path: "/campaign/list",
      method: "POST",
    },
  });
  static readonly inject = [KernelInterfaceResolver, PolicyRepositoryProviderInterfaceResolver] as const;

  private kernel: KernelInterfaceResolver;
  private repository: PolicyRepositoryProviderInterfaceResolver;
  constructor(
    kernel: KernelInterfaceResolver,
    repository: PolicyRepositoryProviderInterfaceResolver,
  ) {
    super();
    this.kernel = kernel;
    this.repository = repository;
  }

  public override async handle(params: ParamsInterface, context?: ContextType): Promise<ResultInterface> {
    // Périmètre lu en session : une valeur nulle n'est pas recopiée et laisserait le corps choisir.
    const user = context?.call?.user;
    assertCallerHasScope({ territory_id: user?.territory_id, operator_id: user?.operator_id, role: user?.role });

    const policies: SerializedPolicyInterface[] = await this.repository.findWhere(params);

    const result: ResultInterface = await Promise.all(
      policies.map(async (r) => {
        const policy: SingleResultInterface = { ...r, params: {} };
        try {
          const importedPolicy = await Policy.import(r);
          policy.params = importedPolicy.params();
          return policy;
        } catch (e) {
          log.warn("list import policy failed", { policy_id: r._id, error: errorCode(e) });
          return policy;
        }
      }),
    );

    if (!params.operator_id) {
      return result;
    }

    const operator: OperatorResultInterface = await this.kernel.call<OperatorParamsInterface, OperatorResultInterface>(
      operatorFindSignature,
      { _id: params.operator_id },
      {
        channel: { service: handlerConfig.service },
        call: { user: { permissions: ["registry.operator.find"] } },
      },
    );

    return result.filter((p) => this.withOperator(p, operator)).filter((p) => this.withoutDraft(p));
  }

  private withoutDraft(p: SingleResultInterface): boolean {
    return p.status !== "draft";
  }

  private withOperator(p: SingleResultInterface, operator: OperatorResultInterface): boolean {
    return (p.params?.allTimeOperators ?? p.params?.operators)?.includes(
      operator.uuid,
    ) as boolean;
  }
}
