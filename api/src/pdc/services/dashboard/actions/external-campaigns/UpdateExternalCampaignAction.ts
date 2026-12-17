import { type ContextType, handler, NotFoundException } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "#/pdc/providers/middleware/index.ts";
import { UpdateExternalCampaign } from "#/pdc/services/dashboard/dto/ExternalCampaigns.ts";
import {
  actorOf,
  assertCanWrite,
  type Caller,
  callerOf,
} from "#/pdc/services/dashboard/helpers/externalCampaignAccess.ts";
import { logExternalCampaignEvent } from "#/pdc/services/dashboard/helpers/externalCampaignAudit.ts";
import {
  assertOperatorsExist,
  resolveDeclaredTerritory,
} from "#/pdc/services/dashboard/helpers/externalCampaignReferences.ts";
import {
  resolveOwnTerritory,
  withCallerTerritory,
} from "#/pdc/services/dashboard/helpers/externalCampaignTerritory.ts";
import {
  type ExternalCampaignRow,
  ExternalCampaignsRepositoryInterfaceResolver,
  type ResolvedTerritory,
} from "#/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";
import { externalCampaignsFeatureMiddleware } from "#/pdc/services/dashboard/middlewares/ExternalCampaignsFeatureMiddleware.ts";

const NOT_FOUND = "Campagne introuvable";

export class UpdateExternalCampaignAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "updateExternalCampaign",
    middlewares: [
      externalCampaignsFeatureMiddleware(),
      ["validate", UpdateExternalCampaign],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        registry: "registry.external_campaign.update",
        operator: "operator.external_campaign.update",
        territory: "territory.external_campaign.update",
      }),
    ],
    apiRoute: {
      path: "/external-campaign",
      action: "dashboard:updateExternalCampaign",
      method: "PUT",
    },
  });
  static readonly inject = [ExternalCampaignsRepositoryInterfaceResolver] as const;

  private repository: ExternalCampaignsRepositoryInterfaceResolver;
  constructor(repository: ExternalCampaignsRepositoryInterfaceResolver) {
    super();
    this.repository = repository;
  }

  public override async handle(data: UpdateExternalCampaign, context: ContextType): Promise<{ success: boolean }> {
    const existing = await this.repository.find(data.uuid);
    if (!existing) throw new NotFoundException(NOT_FOUND);
    const caller = await withCallerTerritory(this.repository, callerOf(context, "registry.external_campaign.update"));
    assertCanWrite(existing, data.operator_ids, caller);
    await assertOperatorsExist(this.repository, data.operator_ids.filter((id) => !existing.operator_ids.includes(id)));
    const { territory_label: _ignored, ...campaign } = data;
    const actor = actorOf(context, caller);
    const { status } = await this.repository.update(
      { ...campaign, ...await this.territoryFor(caller, campaign, existing) },
      actor,
      caller.registry,
    );
    logExternalCampaignEvent("update", context, actor, data.uuid, { before: existing.status, after: status });
    return { success: true };
  }

  // Un territoire ne peut pas déplacer une campagne : elle reste sur son territoire. Un territoire inchangé garde son libellé.
  private async territoryFor(
    caller: Caller,
    campaign: Pick<UpdateExternalCampaign, "territory_type" | "territory_code">,
    existing: ExternalCampaignRow,
  ): Promise<ResolvedTerritory> {
    if (!caller.registry && caller.territory_id !== null) {
      return await resolveOwnTerritory(this.repository, caller.territory_id);
    }
    const unchanged = campaign.territory_type === existing.territory_type &&
      campaign.territory_code === existing.territory_code;
    return unchanged
      ? { ...campaign, territory_label: existing.territory_label }
      : await resolveDeclaredTerritory(this.repository, campaign);
  }
}
