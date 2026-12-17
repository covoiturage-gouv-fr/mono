import type { ContextType } from "@/ilos/common/index.ts";
import { taggedLogger } from "@/lib/logger/tagged.ts";
import type {
  ExternalCampaignActor,
  ExternalCampaignStatus,
} from "#/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";

const log = taggedLogger("[external_campaign]");

export type ExternalCampaignEvent = "create" | "update" | "delete" | "validate" | "reject" | "publish";

// Une ligne par événement, identifiants seulement : jamais de contenu de champ libre (ni motif de refus).
export function logExternalCampaignEvent(
  action: ExternalCampaignEvent,
  context: Pick<ContextType, "call">,
  actor: ExternalCampaignActor,
  uuid: string,
  status: { before?: ExternalCampaignStatus; after: ExternalCampaignStatus | "deleted" },
): void {
  log.info("event", {
    uuid,
    action,
    user_id: actor.user_id ?? undefined,
    operator_id: actor.operator_id ?? undefined,
    territory_id: actor.territory_id ?? undefined,
    role: context?.call?.user?.role,
    status_before: status.before,
    status_after: status.after,
  });
}
