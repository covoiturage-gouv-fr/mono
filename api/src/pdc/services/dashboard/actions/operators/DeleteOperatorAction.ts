import { type ContextType, handler } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { errorCode, taggedLogger } from "@/lib/logger/tagged.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "@/pdc/providers/middleware/helpers.ts";
import { credentialsActor } from "@/pdc/services/auth/helpers/credentialsAudit.ts";
import { DexClient } from "@/pdc/services/auth/providers/DexClient.ts";
import { SessionRepository } from "@/pdc/services/auth/providers/SessionRepository.ts";
import { UserScopeRepository } from "@/pdc/services/auth/providers/UserScopeRepository.ts";
import { DeleteOperator } from "@/pdc/services/dashboard/dto/Operators.ts";
import { OperatorsRepositoryInterfaceResolver } from "@/pdc/services/dashboard/interfaces/OperatorsRepositoryInterface.ts";

const log = taggedLogger("[operator]");

export type ResultInterface = {
  success: boolean;
  message: string;
};

export class DeleteOperatorAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "deleteOperator",
    middlewares: [
      ["validate", DeleteOperator],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        registry: "registry.operator.delete",
        operator: "operator.operator.delete",
      }),
    ],
    apiRoute: {
      path: "/dashboard/operator/:id",
      action: "dashboard:deleteOperator",
      method: "DELETE",
    },
  });
  static readonly inject = [
    OperatorsRepositoryInterfaceResolver,
    DexClient,
    UserScopeRepository,
    SessionRepository,
  ] as const;

  private repository: OperatorsRepositoryInterfaceResolver;
  private dexClient: DexClient;
  private userScopeRepository: UserScopeRepository;
  private sessionRepository: SessionRepository;
  constructor(
    repository: OperatorsRepositoryInterfaceResolver,
    dexClient: DexClient,
    userScopeRepository: UserScopeRepository,
    sessionRepository: SessionRepository,
  ) {
    super();
    this.repository = repository;
    this.dexClient = dexClient;
    this.userScopeRepository = userScopeRepository;
    this.sessionRepository = sessionRepository;
  }

  public override async handle(params: DeleteOperator, context: ContextType): Promise<ResultInterface> {
    // Soft delete keeps the row: the operator's API keys must go explicitly
    try {
      await this.dexClient.deleteAllByOperator(params.id, {
        actor: credentialsActor(context),
        reason: "operator_deleted",
      });
    } catch (e) {
      log.error("operator kept, keys not deleted", { operator_id: params.id, error: errorCode(e) });
      throw e;
    }
    const result = await this.repository.deleteOperator(params);
    log.info("operator deleted", { operator_id: params.id });
    // Les rattachements restent (restauration possible) : on ferme seulement les sessions ouvertes.
    try {
      const userIds = await this.userScopeRepository.userIdsByOperator(params.id);
      await this.sessionRepository.destroyByUsers(userIds);
    } catch (e) {
      log.error("sessions kept, purge failed", { operator_id: params.id, error: errorCode(e) });
    }
    return result;
  }
}
