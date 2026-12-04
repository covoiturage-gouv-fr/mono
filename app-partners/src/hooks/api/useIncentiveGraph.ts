import { DATALAKE_PARTNERS_URL, datalakeFetch } from "@/helpers/datalake";
import { useApi } from "@/hooks/useApi";
import { Periods } from "@/interfaces/vizInterface";

interface UseIncentiveGraphParams {
  campaign_id: number;
  period: Periods;
}

interface IncentiveDataPoint {
  month?: number;
  year?: number;
  start_date?: string;
  journeys: number;
  incented_journeys: number;
}

/**
 * Hook to fetch incentive graph data for a campaign (api-datalake).
 */
export function useIncentiveGraph(
  { campaign_id, period }: UseIncentiveGraphParams,
) {
  const url = `${DATALAKE_PARTNERS_URL}/campaigns/${campaign_id}/incentive/${period}`;
  return useApi<IncentiveDataPoint[]>(url, false, undefined, undefined, datalakeFetch);
}
