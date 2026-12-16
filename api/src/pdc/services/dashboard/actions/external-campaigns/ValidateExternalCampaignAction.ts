import { type ContextType, handler } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { hasPermissionMiddleware } from "@/pdc/providers/middleware/middlewares.ts";
import { ValidateExternalCampaign } from "@/pdc/services/dashboard/dto/ExternalCampaigns.ts";
import { registryActorOf } from "@/pdc/services/dashboard/helpers/externalCampaignAccess.ts";
import { logExternalCampaignEvent } from "@/pdc/services/dashboard/helpers/externalCampaignAudit.ts";
import { ExternalCampaignsRepositoryInterfaceResolver } from "@/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";
import { externalCampaignsFeatureMiddleware } from "@/pdc/services/dashboard/middlewares/ExternalCampaignsFeatureMiddleware.ts";

export class ValidateExternalCampaignAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "validateExternalCampaign",
    middlewares: [
      externalCampaignsFeatureMiddleware(),
      ["validate", ValidateExternalCampaign],
      hasPermissionMiddleware("registry.external_campaign.validate"),
    ],
    apiRoute: {
      path: "/external-campaign/validate",
      action: "dashboard:validateExternalCampaign",
      method: "POST",
    },
  });
  static readonly inject = [ExternalCampaignsRepositoryInterfaceResolver] as const;

  private repository: ExternalCampaignsRepositoryInterfaceResolver;
  constructor(repository: ExternalCampaignsRepositoryInterfaceResolver) {
    super();
    this.repository = repository;
  }

  public override async handle(params: ValidateExternalCampaign, context: ContextType): Promise<{ success: boolean }> {
    const actor = registryActorOf(context);
    await this.repository.validate(params.uuid, params.updated_at, actor.user_id);
    logExternalCampaignEvent("validate", context, actor, params.uuid, { before: "draft", after: "validated" });
    return { success: true };
  }
}
