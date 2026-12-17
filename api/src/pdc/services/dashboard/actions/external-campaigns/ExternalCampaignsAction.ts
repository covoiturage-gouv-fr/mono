import { type ContextType, ForbiddenException, handler } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "@/pdc/providers/middleware/index.ts";
import { ExternalCampaigns, LIMITS } from "@/pdc/services/dashboard/dto/ExternalCampaigns.ts";
import { type Caller, callerOf, viewedAs } from "@/pdc/services/dashboard/helpers/externalCampaignAccess.ts";
import { withCallerTerritory } from "@/pdc/services/dashboard/helpers/externalCampaignTerritory.ts";
import {
  type ExternalCampaignRow,
  ExternalCampaignsRepositoryInterfaceResolver,
} from "#/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";
import { externalCampaignsFeatureMiddleware } from "#/pdc/services/dashboard/middlewares/ExternalCampaignsFeatureMiddleware.ts";

export class ExternalCampaignsAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "externalCampaigns",
    middlewares: [
      externalCampaignsFeatureMiddleware(),
      ["validate", ExternalCampaigns],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        registry: "registry.external_campaign.list",
        operator: "operator.external_campaign.list",
        territory: "territory.external_campaign.list",
      }),
    ],
    apiRoute: {
      path: "/external-campaigns",
      action: "dashboard:externalCampaigns",
      method: "GET",
    },
  });
  static readonly inject = [ExternalCampaignsRepositoryInterfaceResolver] as const;

  private repository: ExternalCampaignsRepositoryInterfaceResolver;
  constructor(repository: ExternalCampaignsRepositoryInterfaceResolver) {
    super();
    this.repository = repository;
  }

  // Un opérateur voit les campagnes où il est listé ; un territoire, celles qu'il a saisies ou qui le concernent.
  public override async handle(params: ExternalCampaigns, context: ContextType): Promise<ExternalCampaignRow[]> {
    return this.rowsFor(
      params,
      await withCallerTerritory(
        this.repository,
        viewedAs(callerOf(context, "registry.external_campaign.list"), params),
      ),
    );
  }

  private async rowsFor(params: ExternalCampaigns, caller: Caller): Promise<ExternalCampaignRow[]> {
    const page = { limit: params.limit ?? LIMITS.liste, offset: params.offset ?? 0 };
    if (caller.registry) return this.repository.list({ uuid: params.uuid, ...page });
    if (caller.territory_id !== null) {
      return this.repository.list({
        uuid: params.uuid,
        territory: { id: caller.territory_id, resolved: caller.territory },
        ...page,
      });
    }
    if (caller.operator_id === null) throw new ForbiddenException("Invalid permissions");
    return this.repository.list({ uuid: params.uuid, operator_id: caller.operator_id, ...page });
  }
}
