import { handler } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "#/pdc/providers/middleware/index.ts";
import {
  SEARCH_LIMITS,
  SearchExternalCampaignTerritories,
  TERRITORY_TYPES,
} from "#/pdc/services/dashboard/dto/ExternalCampaigns.ts";
import {
  ExternalCampaignsRepositoryInterfaceResolver,
  type TerritorySearchResult,
} from "#/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";
import { externalCampaignsFeatureMiddleware } from "#/pdc/services/dashboard/middlewares/ExternalCampaignsFeatureMiddleware.ts";

export class SearchExternalCampaignTerritoriesAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "searchExternalCampaignTerritories",
    middlewares: [
      externalCampaignsFeatureMiddleware(),
      ["validate", SearchExternalCampaignTerritories],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        registry: "registry.external_campaign.territories",
        operator: "operator.external_campaign.territories",
        territory: "territory.external_campaign.territories",
      }),
    ],
    apiRoute: {
      path: "/external-campaign/territories",
      action: "dashboard:searchExternalCampaignTerritories",
      method: "GET",
      rateLimiter: { key: "rl-territory-search", limit: 60, windowMinute: 1 },
      // Référentiel annuel : les réponses 200 seules se mettent en cache privé.
      async responseFn(res, result) {
        res.set("Cache-Control", "private, max-age=3600");
        res.json(result);
      },
    },
  });
  static readonly inject = [ExternalCampaignsRepositoryInterfaceResolver] as const;

  private repository: ExternalCampaignsRepositoryInterfaceResolver;
  constructor(repository: ExternalCampaignsRepositoryInterfaceResolver) {
    super();
    this.repository = repository;
  }

  // Les couples (type, code) renvoyés sont ceux que la création accepte.
  public override async handle(params: SearchExternalCampaignTerritories): Promise<TerritorySearchResult[]> {
    return this.repository.searchTerritories({
      q: params.q,
      types: [...new Set(params.type ?? TERRITORY_TYPES)],
      limit: params.limit ?? SEARCH_LIMITS.limitDefault,
      offset: params.offset ?? 0,
    });
  }
}
