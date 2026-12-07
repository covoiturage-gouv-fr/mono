import Frame from "@/components/observatoire/Frame";
import { GetApiUrl } from "@/helpers/api";
import { useApi } from "@/hooks/useApi";
import { BestTerritoriesDataInterface } from "@/interfaces/observatoire/dataInterfaces";
import { useDashboardContext } from "../../../../context/DashboardProvider";

export default function BestTerritoriesTable({ title, limit }: { title: string; limit: number }) {
  const { dashboard } = useDashboardContext();
  const params = [
    `code=${dashboard.params.code}`,
    `type=${dashboard.params.type}`,
    `observe=${dashboard.params.observe}`,
    `year=${dashboard.params.year}`,
    `limit=${limit}`,
  ];
  const { data, error, loading } = useApi<BestTerritoriesDataInterface[]>(GetApiUrl("best-territories", params));
  const state = loading ? "loading" : error !== null ? "error" : !data?.length ? "empty" : undefined;

  return (
    <Frame
      title={title}
      state={state}
      tableOnly
      table={{
        headers: ["Territoire", "Trajets covoiturés"],
        rows: (data ?? []).map((d, i) => [`${i + 1}. ${d.libelle}`, Number(d.journeys)]),
      }}
      download={data && { data, filename: "top_territoires" }}
    />
  );
}
