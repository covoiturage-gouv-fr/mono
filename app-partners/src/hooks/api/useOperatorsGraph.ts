import { DATALAKE_PARTNERS_URL, datalakeFetch } from "@/helpers/datalake";
import { useApi } from "@/hooks/useApi";
import { Periods } from "@/interfaces/vizInterface";

interface UseOperatorsGraphParams {
  campaign_id: number;
  period: Periods;
}

interface OperatorDataPoint {
  month?: number;
  year?: number;
  start_date?: string;
  operator_name: string;
  journeys: number;
}

/**
 * Hook to fetch operators graph data for a campaign (api-datalake).
 */
export function useOperatorsGraph(
  { campaign_id, period }: UseOperatorsGraphParams,
) {
  const url = `${DATALAKE_PARTNERS_URL}/campaigns/${campaign_id}/operators/${period}`;
  return useApi<OperatorDataPoint[]>(url, false, undefined, undefined, datalakeFetch);
}
