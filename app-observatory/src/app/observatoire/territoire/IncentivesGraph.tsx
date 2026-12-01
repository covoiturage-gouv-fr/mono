"use client";
import Chart from "@/components/observatoire/charts/Chart";
import { useObservatoryData } from "@/hooks/useObservatoryData";
import { IncentiveDataInterface } from "@/interfaces/observatoire/dataInterfaces";
import { distributionSeries } from "./graphs/distribution";

const LABELS = ["Collectivités", "Opérateurs", "Autres", "Sans incitation"];

export default function IncentivesGraph({ title }: { title: string }) {
  const { data, error, loading } = useObservatoryData<IncentiveDataInterface[]>("incentive", [
    "direction=both",
  ]);
  const row = data?.[0];
  // L'API renvoie certaines valeurs en chaîne.
  const values = row ? [row.collectivite, row.operateur, row.autres, row.no_incentive].map(Number) : [];
  const { serie: series, pct } = distributionSeries(values);

  return (
    <Chart
      kind="bar"
      title={title}
      axe="Type d’incitateur"
      labels={LABELS}
      data={[series]}
      formatValue={pct}
      height={350}
      srIntro="Part des trajets par type d’incitateur, tous sens confondus"
      download={{ data: data ?? [], filename: "incitations" }}
      loading={loading}
      error={error}
    />
  );
}
