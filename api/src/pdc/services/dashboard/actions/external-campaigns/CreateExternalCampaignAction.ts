import { type ContextType, handler } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "@/pdc/providers/middleware/index.ts";
import { CreateExternalCampaign } from "@/pdc/services/dashboard/dto/ExternalCampaigns.ts";
import { actorOf, assertCanCreate, callerOf } from "@/pdc/services/dashboard/helpers/externalCampaignAccess.ts";
import { logExternalCampaignEvent } from "@/pdc/services/dashboard/helpers/externalCampaignAudit.ts";
import {
  assertOperatorsExist,
  resolveDeclaredTerritory,
} from "@/pdc/services/dashboard/helpers/externalCampaignReferences.ts";
import {
  resolveOwnTerritory,
  resolveSimulatedTerritory,
} from "@/pdc/services/dashboard/helpers/externalCampaignTerritory.ts";
import { ExternalCampaignsRepositoryInterfaceResolver } from "@/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";
import { externalCampaignsFeatureMiddleware } from "@/pdc/services/dashboard/middlewares/ExternalCampaignsFeatureMiddleware.ts";

export class CreateExternalCampaignAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "createExternalCampaign",
    middlewares: [
      externalCampaignsFeatureMiddleware(),
      ["validate", CreateExternalCampaign],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        registry: "registry.external_campaign.create",
        operator: "operator.external_campaign.create",
        territory: "territory.external_campaign.create",
      }),
    ],
    apiRoute: {
      path: "/external-campaign",
      action: "dashboard:createExternalCampaign",
      method: "POST",
    },
  });
  static readonly inject = [ExternalCampaignsRepositoryInterfaceResolver] as const;

  private repository: ExternalCampaignsRepositoryInterfaceResolver;
  constructor(repository: ExternalCampaignsRepositoryInterfaceResolver) {
    super();
    this.repository = repository;
  }

  public override async handle(data: CreateExternalCampaign, context: ContextType): Promise<{ uuid: string }> {
    const caller = callerOf(context, "registry.external_campaign.create");
    assertCanCreate(data.operator_ids, caller);
    await assertOperatorsExist(this.repository, data.operator_ids);
    const { territory_id, territory_label: _ignored, ...campaign } = data;
    // Registre : territoire simulé ou déclaré ; territoire : le sien ; opérateur : déclaré, vérifié au référentiel.
    const territory = caller.registry
      ? (await resolveSimulatedTerritory(this.repository, caller, territory_id)) ??
        await resolveDeclaredTerritory(this.repository, campaign)
      : caller.territory_id !== null
      ? await resolveOwnTerritory(this.repository, caller.territory_id)
      : await resolveDeclaredTerritory(this.repository, campaign);
    const actor = actorOf(context, caller);
    const created = await this.repository.create({ ...campaign, ...territory }, actor);
    logExternalCampaignEvent("create", context, actor, created.uuid, { after: "draft" });
    return created;
  }
}
