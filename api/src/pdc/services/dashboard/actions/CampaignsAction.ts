import { type ContextType, handler } from "../../../../ilos/common/index.ts";
import { Action as AbstractAction } from "../../../../ilos/core/index.ts";
import { copyFromContextMiddleware, hasPermissionMiddleware } from "../../../providers/middleware/middlewares.ts";
import { Campaigns } from "../dto/Campaigns.ts";
import { CampaignsRepositoryInterfaceResolver } from "../interfaces/CampaignsRepositoryInterface.ts";
import { assertCallerHasScope } from "#/pdc/providers/middleware/Scopes/assertCallerHasScope.ts";

export type CampaignResult = {
  id: string;
  start_date: Date;
  end_date: Date;
  territory_id: string;
  territory_name: string;
  name: string;
  description: string;
  unit: string;
  status: string;
  handler: string;
  incentive_sum: number;
  max_amount: number;
};
export type ResultInterface = {
  meta: {
    page: number;
    total: number;
    totalPages: number;
  };
  data: CampaignResult[];
};

export class CampaignsAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "campaigns",
    middlewares: [
      ["validate", Campaigns],
      hasPermissionMiddleware("common.policy.list"),
      // Le DTO déclare territory_id et operator_id : sans recopie depuis la session, l'appelant
      // choisit lui-même son périmètre et lit les campagnes (et les montants) des autres.
      copyFromContextMiddleware("call.user.territory_id", "territory_id", false),
      copyFromContextMiddleware("call.user.operator_id", "operator_id", false),
    ],
    apiRoute: {
      path: "/dashboard/campaigns",
      action: "dashboard:campaigns",
      method: "GET",
    },
  });
  static readonly inject = [CampaignsRepositoryInterfaceResolver] as const;

  private repository: CampaignsRepositoryInterfaceResolver;
  constructor(repository: CampaignsRepositoryInterfaceResolver) {
    super();
    this.repository = repository;
  }

  public override async handle(params: Campaigns, context: ContextType): Promise<ResultInterface[]> {
    // Périmètre lu en session : une valeur nulle n'est pas recopiée et laisserait le corps choisir.
    const user = context?.call?.user;
    assertCallerHasScope({ territory_id: user?.territory_id, operator_id: user?.operator_id, role: user?.role });
    return this.repository.getCampaigns(params);
  }
}
