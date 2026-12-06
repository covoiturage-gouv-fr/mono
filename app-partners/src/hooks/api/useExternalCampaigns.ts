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

export function useExternalCampaigns(params: { id?: number; operator_id?: number; territory_id?: number } = {}) {
  const query = useRestQuery<ExternalCampaignApiRow[]>("v3", "dashboard/external-campaigns", params, {}, [
    params.id,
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
export const saveExternalCampaign = (form: ExternalCampaignForm, id: number | null, territoryId?: number) =>
  id === null
    ? sendCampaign("POST", "dashboard/external-campaign", { ...toApiPayload(form), territory_id: territoryId })
    : sendCampaign("PUT", "dashboard/external-campaign", { ...toApiPayload(form), id });

export const validateExternalCampaign = (id: number) =>
  sendCampaign("POST", "dashboard/external-campaign/validate", { id });

export const deleteExternalCampaign = (id: number) => sendCampaign("DELETE", `dashboard/external-campaign/${id}`);
