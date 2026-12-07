import { getApiUrl } from "@/helpers/api";
import { campaignErrorMessage } from "@/helpers/externalCampaignErrors";
import {
  type ExternalCampaignApiRow,
  type ExternalCampaignForm,
  fromApiRow,
  toApiPayload,
} from "@/helpers/externalCampaign";
import { send } from "@/hooks/send";
import { useMemo } from "react";
import { useRestQuery } from "./useRestQuery";

export function useExternalCampaigns(params: { uuid?: string; operator_id?: number; territory_id?: number } = {}) {
  const query = useRestQuery<ExternalCampaignApiRow[]>("v3", "dashboard/external-campaigns", params, {}, [
    params.uuid,
    params.operator_id,
    params.territory_id,
  ]);
  const rows = useMemo(() => (query.data ?? []).map(fromApiRow), [query.data]);
  return { ...query, rows };
}

const sendCampaign = async (method: "POST" | "PUT" | "DELETE", path: string, body?: unknown): Promise<void> => {
  await send(method, getApiUrl("v3", path), body, campaignErrorMessage);
};

// territoryId : territoire simulé par l'équipe RPC, à la création seulement.
export const saveExternalCampaign = (form: ExternalCampaignForm, uuid: string | null, territoryId?: number) =>
  uuid === null
    ? sendCampaign("POST", "dashboard/external-campaign", { ...toApiPayload(form), territory_id: territoryId })
    : sendCampaign("PUT", "dashboard/external-campaign", { ...toApiPayload(form), uuid });

// updated_at : valeur lue avec la campagne, l'API refuse si elle a changé depuis.
export const validateExternalCampaign = (uuid: string, updated_at: string) =>
  sendCampaign("POST", "dashboard/external-campaign/validate", { uuid, updated_at });

// Mêmes règles que la validation : updated_at lu avec la campagne, motif d'une ligne pour le refus.
export const rejectExternalCampaign = (uuid: string, updated_at: string, rejection_reason: string) =>
  sendCampaign("POST", "dashboard/external-campaign/reject", { uuid, updated_at, rejection_reason });

export const publishExternalCampaign = (uuid: string, updated_at: string) =>
  sendCampaign("POST", "dashboard/external-campaign/publish", { uuid, updated_at });

export const deleteExternalCampaign = (uuid: string) => sendCampaign("DELETE", `dashboard/external-campaign/${uuid}`);
