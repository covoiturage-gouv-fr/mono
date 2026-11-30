import Chart from "@/components/observatoire/charts/Chart";
import { chartLabels, jusquAuMois, Repere } from "@/helpers/graph";
import { useObservatoryData } from "@/hooks/useObservatoryData";
import { OccupationIndicators } from "@/interfaces/observatoire/componentsInterfaces";

export default function OccupationGraph({
  title,
  indic,
  jusqua,
  reperes,
}: {
  title: string;
  indic: OccupationIndicators;
  /** Dernier mois affiché (YYYY-MM). */
  jusqua?: string;
  reperes?: Repere[];
}) {
  const { data, error, loading, period } = useObservatoryData<
    Record<string, number>[]
  >("evol-occupation", [`indic=${indic}`]);

  const rows = jusqua ? jusquAuMois(data ?? [], jusqua) : (data ?? []);
  const values = rows.map((d) => d[indic]).reverse();

  return (
    <Chart
      kind="line"
      title={title}
      axe="Période"
      reperes={reperes}
      labels={chartLabels(rows, period)}
      data={values}
      download={{ data: rows, filename: "occupation" }}
      loading={loading}
      error={error}
    />
  );
}
