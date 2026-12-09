import Frame from "@/components/observatoire/Frame";
import { GetApiUrl } from "@/helpers/api";
import { useApi } from "@/hooks/useApi";
import { BestFluxDataInterface } from "@/interfaces/observatoire/dataInterfaces";
import { useDashboardContext } from "../../../../context/DashboardProvider";

export default function BestFluxTable({ title, limit }: { title: string; limit: number }) {
  const { dashboard } = useDashboardContext();
  const params = [
    `code=${dashboard.params.code}`,
    `type=${dashboard.params.type}`,
    `year=${dashboard.params.year}`,
    `limit=${limit}`,
  ];
  const { data, error, loading } = useApi<BestFluxDataInterface[]>(GetApiUrl("best-flux", params));
  const state = loading ? "loading" : error !== null ? "error" : !data?.length ? "empty" : undefined;

  return (
    <Frame
      title={title}
      state={state}
      tableOnly
      table={{
        headers: ["Trajet", "Trajets covoiturés"],
        rows: (data ?? []).map((d, i) => [`${i + 1}. ${d.l_territory_1} – ${d.l_territory_2}`, Number(d.journeys)]),
      }}
      download={data && { data, filename: "top_trajets" }}
    />
  );
}
