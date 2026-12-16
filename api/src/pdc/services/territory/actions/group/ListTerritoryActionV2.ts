import { type ContextType, handler } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { copyFromContextMiddleware, hasPermissionMiddleware } from "@/pdc/providers/middleware/index.ts";

import { UserScopeRepository } from "@/pdc/services/auth/providers/UserScopeRepository.ts";
import { type Infer, integer, object, optional } from "@/lib/superstruct/index.ts";
import { Boolean, CoerceNumberMinMax, Id, Varchar } from "@/pdc/providers/superstruct/shared/index.ts";
import type { ResultInterface } from "@/pdc/services/territory/contracts/list.contract.ts";
import { TerritoryRepositoryProviderInterfaceResolver } from "../../interfaces/TerritoryRepositoryProviderInterface.ts";

export const TerritoryParamsValidator = object({
  id: optional(Id),
  // 200 = plus grande limite demandée par le dashboard (sélecteurs de territoire).
  limit: optional(CoerceNumberMinMax(integer(), 1, 200)),
  offset: optional(Id),
  search: optional(Varchar),
  operator_id: optional(Id),
  policy: optional(Boolean),
});
export type TerritoryParams = Infer<typeof TerritoryParamsValidator>;
// `territory_ids` n'est jamais lu depuis la requête : il est posé par l'action.
export type TerritoryListParams = TerritoryParams & { territory_ids?: number[] };

export class ListTerritoryActionV2 extends AbstractAction {
  static readonly ilos = handler({
    service: "territory",
    method: "territoryList",
    middlewares: [
      copyFromContextMiddleware(`call.user.operator_id`, "operator_id", false),
      hasPermissionMiddleware("common.territory.list"),
      ["validate-superstruct", TerritoryParamsValidator],
    ],
    apiRoute: {
      path: "/dashboard/territories",
      action: "dashboard:territories",
      successHttpCode: 200,
      method: "GET",
    },
  });
  static readonly inject = [TerritoryRepositoryProviderInterfaceResolver, UserScopeRepository] as const;

  private territoryRepository: TerritoryRepositoryProviderInterfaceResolver;
  private userScopeRepository: UserScopeRepository;
  constructor(
    territoryRepository: TerritoryRepositoryProviderInterfaceResolver,
    userScopeRepository: UserScopeRepository,
  ) {
    super();
    this.territoryRepository = territoryRepository;
    this.userScopeRepository = userScopeRepository;
  }

  public override async handle(params: TerritoryParams, context: ContextType): Promise<ResultInterface> {
    const { territory_ids: _ignored, ...safe } = params as TerritoryListParams;
    const user = context?.call?.user;
    const role = String(user?.role);

    // Le middleware ne recopie rien sans operator_id en session : on ferme ici plutôt que de tout lister.
    if (role.startsWith("operator.")) {
      const { operator_id: _requested, ...rest } = safe;
      return user.operator_id === undefined || user.operator_id === null
        ? this.territoryRepository.list({ ...rest, territory_ids: [] })
        : this.territoryRepository.list({ ...rest, operator_id: user.operator_id });
    }
    if (!role.startsWith("territory.")) return this.territoryRepository.list(safe);

    // Tous les rattachements, pas seulement le territoire actif : le sélecteur de bascule en dépend.
    const scopes = await this.userScopeRepository.findByUser(user._id);
    const territory_ids = scopes.flatMap((s) => s.territory_id === undefined ? [] : [s.territory_id]);
    return this.territoryRepository.list({ ...safe, territory_ids });
  }
}
