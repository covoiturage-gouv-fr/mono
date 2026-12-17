import { type ContextType, handler, NotFoundException } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "#/pdc/providers/middleware/index.ts";
import { ExternalCampaignId } from "#/pdc/services/dashboard/dto/ExternalCampaigns.ts";
import { actorOf, assertCanWrite, callerOf } from "#/pdc/services/dashboard/helpers/externalCampaignAccess.ts";
import { logExternalCampaignEvent } from "#/pdc/services/dashboard/helpers/externalCampaignAudit.ts";
import { withCallerTerritory } from "#/pdc/services/dashboard/helpers/externalCampaignTerritory.ts";
import { ExternalCampaignsRepositoryInterfaceResolver } from "#/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";
import { externalCampaignsFeatureMiddleware } from "#/pdc/services/dashboard/middlewares/ExternalCampaignsFeatureMiddleware.ts";

export class DeleteExternalCampaignAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "deleteExternalCampaign",
    middlewares: [
      externalCampaignsFeatureMiddleware(),
      ["validate", ExternalCampaignId],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        registry: "registry.external_campaign.delete",
        operator: "operator.external_campaign.delete",
        territory: "territory.external_campaign.delete",
      }),
    ],
    apiRoute: {
      path: "/external-campaign/:uuid",
      action: "dashboard:deleteExternalCampaign",
      method: "DELETE",
    },
  });
  static readonly inject = [ExternalCampaignsRepositoryInterfaceResolver] as const;

  private repository: ExternalCampaignsRepositoryInterfaceResolver;
  constructor(repository: ExternalCampaignsRepositoryInterfaceResolver) {
    super();
    this.repository = repository;
  }

  public override async handle(params: ExternalCampaignId, context: ContextType): Promise<{ success: boolean }> {
    const existing = await this.repository.find(params.uuid);
    if (!existing) throw new NotFoundException("Campagne introuvable");
    const caller = await withCallerTerritory(this.repository, callerOf(context, "registry.external_campaign.delete"));
    assertCanWrite(existing, null, caller);
    const actor = actorOf(context, caller);
    await this.repository.delete(params.uuid, actor, caller.registry);
    logExternalCampaignEvent("delete", context, actor, params.uuid, { before: existing.status, after: "deleted" });
    return { success: true };
  }
}
