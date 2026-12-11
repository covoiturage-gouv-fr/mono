"use client";
import Chart from "@/components/observatoire/charts/Chart";
import { INCENTIVE_LABELS, incentiveGroups } from "@/helpers/incentive";
import { useObservatoryData } from "@/hooks/useObservatoryData";
import { IncentiveDataInterface } from "@/interfaces/observatoire/dataInterfaces";
import { distributionSeries } from "./graphs/distribution";

export default function IncentivesGraph({ title }: { title: string }) {
  const { data, error, loading } = useObservatoryData<IncentiveDataInterface[]>("incentive", [
    "direction=both",
  ]);
  const values = incentiveGroups(data?.[0]);
  const { serie: series, pct } = distributionSeries(values);

  return (
    <Chart
      kind="bar"
      title={title}
      axe="Financeurs"
      labels={INCENTIVE_LABELS}
      data={[series]}
      formatValue={pct}
      height={350}
      srIntro="Part des trajets selon qui finance l’incitation, tous sens confondus"
      download={{ data: data ?? [], filename: "incitations" }}
      loading={loading}
      error={error}
    />
  );
}
