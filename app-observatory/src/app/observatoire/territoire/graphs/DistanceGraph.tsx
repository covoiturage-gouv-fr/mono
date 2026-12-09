import Chart from "@/components/observatoire/charts/Chart";
import { chartLabels, untilMonth, Marker } from "@/helpers/graph";
import { useObservatoryData } from "@/hooks/useObservatoryData";

export default function DistanceGraph({
  title,
  until,
  markers,
}: {
  title: string;
  /** Dernier mois affiché (YYYY-MM). */
  until?: string;
  markers?: Marker[];
}) {
  const { data, error, loading, period } = useObservatoryData<
    Record<string, number>[]
  >("evol-flux", ["indic=distance"]);

  // Distance moyenne par trajet = distance totale / nombre de trajets.
  const rows = until ? untilMonth(data ?? [], until) : (data ?? []);
  const values = rows.map((d) => d.distance / d.journeys).reverse();

  return (
    <Chart
      kind="line"
      title={title}
      axe="Période"
      markers={markers}
      labels={chartLabels(rows, period)}
      data={values}
      unit="km"
      download={{ data: rows, filename: "distance" }}
      loading={loading}
      error={error}
    />
  );
}
