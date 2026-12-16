import type { ContextType } from "@/ilos/common/index.ts";
import { taggedLogger } from "@/lib/logger/tagged.ts";
import { keyRef } from "@/pdc/services/auth/providers/RevokedCredentialsRepository.ts";

const log = taggedLogger("[credentials]");

export type CredentialsActor = { user_id?: number; role?: string };
export type DeleteReason = "user" | "operator_deleted";
export type DeleteAudit = { actor: CredentialsActor; reason: DeleteReason };

export type CredentialsEvent = {
  action: "create" | "delete";
  outcome: "success" | "failure";
  operator_id: number;
  key?: string;
  actor: CredentialsActor;
  reason?: DeleteReason;
  error?: string;
  remaining?: number;
};

export const credentialsActor = (context: Pick<ContextType, "call">): CredentialsActor => ({
  user_id: context?.call?.user?._id,
  role: context?.call?.user?.role,
});

// Une ligne par événement, identifiants seulement : jamais le libellé, la clé entière ni le secret.
export function logCredentialsEvent(e: CredentialsEvent): void {
  log[e.outcome === "success" ? "info" : "warn"]("event", {
    action: e.action,
    outcome: e.outcome,
    operator_id: e.operator_id,
    key: e.key && keyRef(e.key),
    user_id: e.actor.user_id,
    role: e.actor.role,
    reason: e.reason,
    error: e.error,
    remaining: e.remaining,
  });
}
