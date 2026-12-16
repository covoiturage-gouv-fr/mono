import { type ContextType, handler } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { hasPermissionMiddleware } from "#/pdc/providers/middleware/middlewares.ts";
import { RejectExternalCampaign } from "#/pdc/services/dashboard/dto/ExternalCampaigns.ts";
import { registryActorOf } from "#/pdc/services/dashboard/helpers/externalCampaignAccess.ts";
import { logExternalCampaignEvent } from "#/pdc/services/dashboard/helpers/externalCampaignAudit.ts";
import { ExternalCampaignsRepositoryInterfaceResolver } from "#/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";
import { externalCampaignsFeatureMiddleware } from "#/pdc/services/dashboard/middlewares/ExternalCampaignsFeatureMiddleware.ts";

export class RejectExternalCampaignAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "rejectExternalCampaign",
    middlewares: [
      externalCampaignsFeatureMiddleware(),
      ["validate", RejectExternalCampaign],
      hasPermissionMiddleware("registry.external_campaign.reject"),
    ],
    apiRoute: {
      path: "/external-campaign/reject",
      action: "dashboard:rejectExternalCampaign",
      method: "POST",
    },
  });
  static readonly inject = [ExternalCampaignsRepositoryInterfaceResolver] as const;

  private repository: ExternalCampaignsRepositoryInterfaceResolver;
  constructor(repository: ExternalCampaignsRepositoryInterfaceResolver) {
    super();
    this.repository = repository;
  }

  public override async handle(params: RejectExternalCampaign, context: ContextType): Promise<{ success: boolean }> {
    const actor = registryActorOf(context);
    await this.repository.reject(params.uuid, params.updated_at, params.rejection_reason, actor.user_id);
    logExternalCampaignEvent("reject", context, actor, params.uuid, { before: "draft", after: "rejected" });
    return { success: true };
  }
}
