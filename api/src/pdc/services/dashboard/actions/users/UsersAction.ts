import { type ContextType, handler } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "#/pdc/providers/middleware/index.ts";
import { Users } from "#/pdc/services/dashboard/dto/Users.ts";
import { UsersRepositoryInterfaceResolver } from "#/pdc/services/dashboard/interfaces/UsersRepositoryInterface.ts";
import { MANAGE_SCOPES_PERMISSION } from "#/pdc/services/dashboard/middlewares/UserScopeGuardMiddleware.ts";

export type UserResult = {
  id: number;
  firstname?: string | null;
  lastname?: string | null;
  email: string;
  operator_id?: number;
  territory_id?: number;
  role: string;
  login_siret?: string | null;
  // Nombre total de périmètres du compte, indépendant du filtre du caller.
  scopes_count: number;
  // Périmètres territoire du compte, défaut en tête ; nom et SIRET du territoire pour l'affichage.
  scopes: Array<{ territory_id: number; is_default: boolean; territory_name: string | null; siret: string | null }>;
};
export type ResultInterface = {
  meta: {
    page: number;
    total: number;
    totalPages: number;
  };
  data: UserResult[];
};

/**
 * Sans `manageScopes`, ni le détail des périmètres ni le SIRET de connexion : le premier
 * cartographie les rattachements hors du périmètre de l'appelant, le second sert au contrôle
 * ProConnect. Seul `scopes_count` reste, il porte les libellés de suppression du dashboard.
 */
export function maskPrivilegedFields(result: ResultInterface, context: ContextType): ResultInterface {
  const permissions = (context?.call?.user?.permissions ?? []) as string[];
  if (permissions.includes(MANAGE_SCOPES_PERMISSION)) return result;

  return {
    ...result,
    data: result.data.map(({ login_siret: _login_siret, scopes: _scopes, ...row }) => ({ ...row, scopes: [] })),
  };
}

export class UsersAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "users",
    middlewares: [
      ["validate", Users],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        registry: "registry.user.list",
        territory: "territory.user.list",
        operator: "operator.user.list",
      }),
    ],
    apiRoute: {
      path: "/dashboard/users",
      action: "dashboard:users",
      method: "GET",
    },
  });
  static readonly inject = [UsersRepositoryInterfaceResolver] as const;

  private repository: UsersRepositoryInterfaceResolver;
  constructor(repository: UsersRepositoryInterfaceResolver) {
    super();
    this.repository = repository;
  }

  public override async handle(params: Users, context: ContextType): Promise<ResultInterface> {
    return maskPrivilegedFields(await this.repository.getUsers(params), context);
  }
}
