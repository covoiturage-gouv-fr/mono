import Chart from "@/components/observatoire/charts/Chart";
import { chartLabels, untilMonth, Marker } from "@/helpers/graph";
import { useObservatoryData } from "@/hooks/useObservatoryData";
import { OccupationIndicators } from "@/interfaces/observatoire/componentsInterfaces";

export default function OccupationGraph({
  title,
  indic,
  until,
  markers,
}: {
  title: string;
  indic: OccupationIndicators;
  /** Dernier mois affiché (YYYY-MM). */
  until?: string;
  markers?: Marker[];
}) {
  const { data, error, loading, period } = useObservatoryData<
    Record<string, number>[]
  >("evol-occupation", [`indic=${indic}`, ...(until ? [`until=${until}`] : [])]);

  const rows = until ? untilMonth(data ?? [], until) : (data ?? []);
  const values = rows.map((d) => d[indic]).reverse();

  return (
    <Chart
      kind="line"
      title={title}
      axe="Période"
      markers={markers}
      labels={chartLabels(rows, period)}
      data={values}
      download={{ data: rows, filename: "occupation" }}
      loading={loading}
      error={error}
    />
  );
}
