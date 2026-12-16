import { type ContextType, handler } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { hasPermissionMiddleware } from "@/pdc/providers/middleware/middlewares.ts";
import { PublishExternalCampaign } from "@/pdc/services/dashboard/dto/ExternalCampaigns.ts";
import { registryActorOf } from "@/pdc/services/dashboard/helpers/externalCampaignAccess.ts";
import { logExternalCampaignEvent } from "@/pdc/services/dashboard/helpers/externalCampaignAudit.ts";
import { ExternalCampaignsRepositoryInterfaceResolver } from "@/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";
import { externalCampaignsFeatureMiddleware } from "@/pdc/services/dashboard/middlewares/ExternalCampaignsFeatureMiddleware.ts";

export class PublishExternalCampaignAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "publishExternalCampaign",
    middlewares: [
      externalCampaignsFeatureMiddleware(),
      ["validate", PublishExternalCampaign],
      hasPermissionMiddleware("registry.external_campaign.publish"),
    ],
    apiRoute: {
      path: "/external-campaign/publish",
      action: "dashboard:publishExternalCampaign",
      method: "POST",
    },
  });
  static readonly inject = [ExternalCampaignsRepositoryInterfaceResolver] as const;

  private repository: ExternalCampaignsRepositoryInterfaceResolver;
  constructor(repository: ExternalCampaignsRepositoryInterfaceResolver) {
    super();
    this.repository = repository;
  }

  public override async handle(params: PublishExternalCampaign, context: ContextType): Promise<{ success: boolean }> {
    const actor = registryActorOf(context);
    await this.repository.publish(params.uuid, params.updated_at, actor.user_id);
    logExternalCampaignEvent("publish", context, actor, params.uuid, { before: "validated", after: "published" });
    return { success: true };
  }
}
