import Chart from "@/components/observatoire/charts/Chart";
import { chartLabels, jusquAuMois, Repere } from "@/helpers/graph";
import { useObservatoryData } from "@/hooks/useObservatoryData";
import { FluxIndicators } from "@/interfaces/observatoire/componentsInterfaces";

export default function FluxGraph({
  title,
  indic,
  jusqua,
  reperes,
}: {
  title: string;
  indic: FluxIndicators;
  /** Dernier mois affiché (YYYY-MM) ; absent = tout sauf le dernier point. */
  jusqua?: string;
  reperes?: Repere[];
}) {
  const { data, error, loading, period } = useObservatoryData<
    Record<string, number>[]
  >("evol-flux", [`indic=${indic}`]);

  // Sans borne, on écarte le dernier point (mois en cours, incomplet).
  const rows = jusqua ? jusquAuMois(data ?? [], jusqua) : (data ?? []).slice(1);
  const values = rows.map((d) => d[indic]).reverse();

  return (
    <Chart
      kind="line"
      title={title}
      axe="Période"
      reperes={reperes}
      labels={chartLabels(rows, period)}
      data={values}
      unit="trajets"
      download={{ data: rows, filename: "flux" }}
      loading={loading}
      error={error}
    />
  );
}
