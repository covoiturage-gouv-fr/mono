import { handler } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "#/pdc/providers/middleware/index.ts";
import { CampaignApdf } from "#/pdc/services/dashboard/dto/CampaignApdf.ts";
import {
  CampaignsRepositoryInterfaceResolver,
  type ScopedCampaignApdfParams,
} from "#/pdc/services/dashboard/interfaces/CampaignsRepositoryInterface.ts";

export type ResultInterface = {
  signed_url: string;
  key: string;
  size: number;
  operator_id: number;
  campaign_id: number;
  datetime: Date;
  name: string;
}[];

export class CampaignApdfAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "campaignApdf",
    middlewares: [
      ["validate", CampaignApdf],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        territory: "territory.apdf.list",
        operator: "operator.apdf.list",
        registry: "registry.apdf.list",
      }),
    ],
    apiRoute: {
      path: "/dashboard/campaign-apdf",
      action: "dashboard:campaignApdf",
      method: "GET",
    },
  });
  static readonly inject = [CampaignsRepositoryInterfaceResolver] as const;

  private repository: CampaignsRepositoryInterfaceResolver;
  constructor(repository: CampaignsRepositoryInterfaceResolver) {
    super();
    this.repository = repository;
  }

  // `validate` précède la recopie de périmètre : l'appelant ne peut pas fournir lui-même
  // territory_id / operator_id (le DTO les refuse), ils viennent donc bien de sa session.
  public override async handle(params: ScopedCampaignApdfParams): Promise<ResultInterface> {
    return this.repository.getCampaignApdf(params);
  }
}
