import Cadre from "@/components/observatoire/Cadre";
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
  const etat = loading ? "chargement" : error !== null ? "erreur" : !data?.length ? "vide" : undefined;

  return (
    <Cadre
      title={title}
      etat={etat}
      tableauSeul
      tableau={{
        headers: ["Trajet", "Trajets covoiturés"],
        rows: (data ?? []).map((d, i) => [`${i + 1}. ${d.l_territory_1} – ${d.l_territory_2}`, Number(d.journeys)]),
      }}
      download={data && { data, filename: "top_trajets" }}
    />
  );
}
