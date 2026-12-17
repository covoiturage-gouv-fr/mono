import { ConflictException, type ContextType, ForbiddenException } from "@/ilos/common/index.ts";
import type {
  ExternalCampaignActor,
  ExternalCampaignStatus,
  ResolvedTerritory,
} from "#/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";

export const PUBLISHED_MESSAGE = "Campagne publiée : contactez l'équipe RPC pour la modifier";

export type Caller = {
  registry: boolean;
  operator_id: number | null;
  territory_id: number | null;
  // couple type/code du datalake du territoire appelant, résolu par withTerritory
  territory: Pick<ResolvedTerritory, "territory_type" | "territory_code"> | null;
};
type Owned = {
  territory_type: string;
  territory_code: string;
  operator_ids: number[];
  created_by_operator_id: number | null;
  created_by_territory_id: number | null;
  status: ExternalCampaignStatus;
};

// L'équipe RPC se reconnaît à sa permission, pas à l'absence d'operator_id (mode simulation).
// Un périmètre est opérateur XOR territoire : on ne garde que celui de la session.
export function callerOf(
  context: Pick<ContextType, "call">,
  registryPermission = "registry.external_campaign.update",
): Caller {
  const user = context?.call?.user;
  const permissions = (user?.permissions ?? []) as string[];
  const operator_id = user?.operator_id ?? null;
  return {
    registry: permissions.includes(registryPermission),
    operator_id,
    territory_id: operator_id === null ? user?.territory_id ?? null : null,
    territory: null,
  };
}

// Utilisateur de la session (absent pour une clé d'API) et son périmètre ; l'équipe RPC n'a ni opérateur ni territoire.
const userIdOf = (context: Pick<ContextType, "call">): number | null => {
  const id = context?.call?.user?._id;
  return typeof id === "number" ? id : null;
};

export const actorOf = (context: Pick<ContextType, "call">, caller: Caller): ExternalCampaignActor => ({
  user_id: userIdOf(context),
  operator_id: caller.registry ? null : caller.operator_id,
  territory_id: caller.registry ? null : caller.territory_id,
});

// Validation, refus et publication : équipe RPC seule, sans périmètre.
export const registryActorOf = (context: Pick<ContextType, "call">): ExternalCampaignActor => ({
  user_id: userIdOf(context),
  operator_id: null,
  territory_id: null,
});

export const withTerritory = (caller: Caller, resolved: ResolvedTerritory | null): Caller => ({
  ...caller,
  territory: resolved ? { territory_type: resolved.territory_type, territory_code: resolved.territory_code } : null,
});

// Mode simulation de l'espace partenaire : l'équipe RPC lit comme l'opérateur ou le territoire choisi.
export function viewedAs(caller: Caller, params: { operator_id?: number; territory_id?: number }): Caller {
  if (!caller.registry) return caller;
  if (params.operator_id) {
    return { registry: false, operator_id: params.operator_id, territory_id: null, territory: null };
  }
  if (params.territory_id) {
    return { registry: false, operator_id: null, territory_id: params.territory_id, territory: null };
  }
  return caller;
}

const isOnly = (ids: number[], operatorId: number | null) =>
  operatorId !== null && ids.length === 1 && ids[0] === operatorId;

// Un territoire a la main sur les campagnes qu'il a saisies et sur toutes celles qui portent sur lui
// (y compris celles d'un opérateur : il peut corriger ou retirer un brouillon qui bloque sa date).
const territoryOwns = (row: Owned, caller: Caller) =>
  caller.territory_id !== null && (
    row.created_by_territory_id === caller.territory_id ||
    (caller.territory !== null &&
      row.territory_type === caller.territory.territory_type &&
      row.territory_code === caller.territory.territory_code)
  );

// Un opérateur ne déclare que des campagnes dont il est le seul opérateur (multi-opérateurs = équipe RPC
// ou territoire). Un territoire choisit ses opérateurs ; son territoire est imposé par l'API.
export function assertCanCreate(operatorIds: number[], caller: Caller): void {
  if (caller.registry || caller.territory_id !== null) return;
  if (!isOnly(operatorIds, caller.operator_id)) {
    throw new ForbiddenException("Une campagne multi-opérateurs est saisie par l'équipe RPC ou le territoire");
  }
}

export function assertCanWrite(existing: Owned, nextOperatorIds: number[] | null, caller: Caller): void {
  if (caller.registry) return;
  const owns = caller.territory_id !== null
    ? territoryOwns(existing, caller)
    : existing.created_by_operator_id === caller.operator_id && isOnly(existing.operator_ids, caller.operator_id);
  if (!owns) throw new ForbiddenException("Campagne en lecture seule : contactez l'équipe RPC");
  if (existing.status === "published") throw new ConflictException(PUBLISHED_MESSAGE);
  if (nextOperatorIds) assertCanCreate(nextOperatorIds, caller);
}
