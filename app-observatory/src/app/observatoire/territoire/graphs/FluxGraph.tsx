import Chart from "@/components/observatoire/charts/Chart";
import { chartLabels, untilMonth, Marker } from "@/helpers/graph";
import { useObservatoryData } from "@/hooks/useObservatoryData";
import { FluxIndicators } from "@/interfaces/observatoire/componentsInterfaces";

export default function FluxGraph({
  title,
  indic,
  until,
  markers,
}: {
  title: string;
  indic: FluxIndicators;
  /** Dernier mois affiché (YYYY-MM) ; absent = tout sauf le dernier point. */
  until?: string;
  markers?: Marker[];
}) {
  const { data, error, loading, period } = useObservatoryData<
    Record<string, number>[]
  >("evol-flux", [`indic=${indic}`, ...(until ? [`until=${until}`] : [])]);

  // Sans borne, on écarte le dernier point (mois en cours, incomplet).
  const rows = until ? untilMonth(data ?? [], until) : (data ?? []).slice(1);
  const values = rows.map((d) => d[indic]).reverse();

  return (
    <Chart
      kind="line"
      title={title}
      axe="Période"
      markers={markers}
      labels={chartLabels(rows, period)}
      data={values}
      unit={indic === "passengers" ? "passagers" : "trajets"}
      download={{ data: rows, filename: "flux" }}
      loading={loading}
      error={error}
    />
  );
}
