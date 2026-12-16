import { type ContextType, ForbiddenException, handler, NotFoundException } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { errorCode, taggedLogger } from "@/lib/logger/tagged.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "@/pdc/providers/middleware/index.ts";
import { SessionRepository } from "@/pdc/services/auth/providers/SessionRepository.ts";
import { DeleteUser } from "@/pdc/services/dashboard/dto/Users.ts";
import { UserScopeRepository } from "@/pdc/services/auth/providers/UserScopeRepository.ts";
import { UsersRepositoryInterfaceResolver } from "@/pdc/services/dashboard/interfaces/UsersRepositoryInterface.ts";
import {
  canManageRole,
  MANAGE_SCOPES_PERMISSION,
} from "@/pdc/services/dashboard/middlewares/UserScopeGuardMiddleware.ts";
const log = taggedLogger("[session]");

export type ResultInterface = {
  success: boolean;
  message: string;
  outcome: "user_deleted" | "scope_released";
};

export class DeleteUserAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "deleteUser",
    middlewares: [
      ["validate", DeleteUser],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        registry: "registry.user.delete",
        territory: "territory.user.delete",
        operator: "operator.user.delete",
      }),
    ],
    apiRoute: {
      path: "/dashboard/user/:id",
      action: "dashboard:deleteUser",
      method: "DELETE",
    },
  });
  static readonly inject = [UsersRepositoryInterfaceResolver, SessionRepository, UserScopeRepository] as const;

  private repository: UsersRepositoryInterfaceResolver;
  private sessionRepository: SessionRepository;
  private userScopeRepository: UserScopeRepository;
  constructor(
    repository: UsersRepositoryInterfaceResolver,
    sessionRepository: SessionRepository,
    userScopeRepository: UserScopeRepository,
  ) {
    super();
    this.repository = repository;
    this.sessionRepository = sessionRepository;
    this.userScopeRepository = userScopeRepository;
  }

  public override async handle(params: DeleteUser, context: ContextType): Promise<ResultInterface> {
    if (context?.call?.user?._id === params.id) {
      throw new ForbiddenException("Suppression de son propre compte interdite");
    }

    await this.assertRoleManageable(params.id, context);

    const result = await this.repository.deleteUser(params);
    // Purge aussi sur retrait de périmètre : sinon la session en cours garde le territoire révoqué.
    // Redis en échec ne doit pas faire répondre 500 à une suppression déjà effectuée.
    try {
      await this.sessionRepository.destroyByUser(params.id);
    } catch (e) {
      log.error("purge failed", { user_id: params.id, error: errorCode(e) });
    }
    return result;
  }

  // Hors permission d'administration : 404 si la cible n'est pas dans le périmètre actif de la session
  // (même réponse qu'un compte inconnu), 403 si le compte du périmètre n'est pas gérable par son rôle.
  private async assertRoleManageable(targetId: number, context: ContextType): Promise<void> {
    const caller = context?.call?.user;
    if (((caller?.permissions ?? []) as string[]).includes(MANAGE_SCOPES_PERMISSION)) return;

    const inScope = caller?.operator_id != null
      ? await this.userScopeRepository.userHasOperator(targetId, caller.operator_id)
      : caller?.territory_id != null
      ? await this.userScopeRepository.userHasTerritory(targetId, caller.territory_id)
      : false;
    if (!inScope) throw new NotFoundException();

    const access = await this.repository.findUserAccess(targetId, caller ?? {});
    if (access && !canManageRole(caller?.role ?? "", access.role)) {
      throw new ForbiddenException("Compte d'une autre famille ou d'un rang supérieur");
    }
  }
}
