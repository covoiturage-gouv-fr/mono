import { handler } from "#/ilos/common/index.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { object } from "#/lib/superstruct/index.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "#/pdc/providers/middleware/helpers.ts";
import { Id } from "#/pdc/providers/superstruct/shared/index.ts";
import { SessionRepository } from "#/pdc/services/auth/providers/SessionRepository.ts";
import { UserScopeRepository } from "#/pdc/services/auth/providers/UserScopeRepository.ts";
import { TerritoryRepositoryProviderInterfaceResolver } from "#/pdc/services/territory/interfaces/TerritoryRepositoryProviderInterface.ts";

const log = taggedLogger("[territory]");

export interface ParamsInterface {
  id: number;
}

export const DeleteTerritory = object({
  id: Id,
});

export class DeleteTerritoryActionV2 extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "deleteTerritory",
    middlewares: [
      ["validate-superstruct", DeleteTerritory],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        registry: "registry.territory.delete",
        territory: "territory.territory.delete", // TODO: FIXME: remove this and copyGroupIdAndApplyGroupPermissionMiddlewares will throw 'no permissions defined'
      }),
    ],
    apiRoute: {
      path: "/dashboard/territory/:id",
      action: "dashboard:deleteTerritory",
      method: "DELETE",
    },
  });
  static readonly inject = [
    TerritoryRepositoryProviderInterfaceResolver,
    UserScopeRepository,
    SessionRepository,
  ] as const;

  private territoryRepository: TerritoryRepositoryProviderInterfaceResolver;
  private userScopeRepository: UserScopeRepository;
  private sessionRepository: SessionRepository;
  constructor(
    territoryRepository: TerritoryRepositoryProviderInterfaceResolver,
    userScopeRepository: UserScopeRepository,
    sessionRepository: SessionRepository,
  ) {
    super();
    this.territoryRepository = territoryRepository;
    this.userScopeRepository = userScopeRepository;
    this.sessionRepository = sessionRepository;
  }

  public override async handle(params: ParamsInterface): Promise<void> {
    await this.territoryRepository.delete(params.id);
    // Les rattachements restent (restauration possible) : on ferme seulement les sessions ouvertes.
    try {
      const userIds = await this.userScopeRepository.userIdsByTerritory(params.id);
      await this.sessionRepository.destroyByUsers(userIds);
    } catch (e) {
      log.error("sessions kept, purge failed", { territory_id: params.id, error: errorCode(e) });
    }
  }
}
