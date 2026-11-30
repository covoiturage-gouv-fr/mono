import Chart from "@/components/observatoire/charts/Chart";
import { chartLabels, jusquAuMois, Repere } from "@/helpers/graph";
import { useObservatoryData } from "@/hooks/useObservatoryData";

export default function DistanceGraph({
  title,
  jusqua,
  reperes,
}: {
  title: string;
  /** Dernier mois affiché (YYYY-MM). */
  jusqua?: string;
  reperes?: Repere[];
}) {
  const { data, error, loading, period } = useObservatoryData<
    Record<string, number>[]
  >("evol-flux", ["indic=distance"]);

  // Distance moyenne par trajet = distance totale / nombre de trajets.
  const rows = jusqua ? jusquAuMois(data ?? [], jusqua) : (data ?? []);
  const values = rows.map((d) => d.distance / d.journeys).reverse();

  return (
    <Chart
      kind="line"
      title={title}
      axe="Période"
      reperes={reperes}
      labels={chartLabels(rows, period)}
      data={values}
      unit="km"
      download={{ data: rows, filename: "distance" }}
      loading={loading}
      error={error}
    />
  );
}
