import Chart from "@/components/observatoire/charts/Chart";
import { useObservatoryData } from "@/hooks/useObservatoryData";
import { DistributionDistanceDataInterface } from "@/interfaces/observatoire/dataInterfaces";
import { distributionSeries } from "./distribution";

const LABELS = ["< 10 km", "10-20 km", "20-30 km", "30-40 km", "40-50 km", "> 50 km"];

export default function DistanceDistributionGraph({ title }: { title: string }) {
  const { data, error, loading } = useObservatoryData<DistributionDistanceDataInterface[]>(
    "journeys-by-distances",
    ["direction=both"],
  );

  const values = data?.find((d) => d.direction === "both")?.distances.map((d) => d.journeys) ?? [];
  const { serie: series, pct } = distributionSeries(values);

  return (
    <Chart
      kind="bar"
      title={title}
      axe="Distance"
      labels={LABELS}
      data={[series]}
      formatValue={pct}
      height={350}
      srIntro="Répartition des trajets par distance (tout sens confondus)"
      download={{ data: data ?? [], filename: "repartition_distance" }}
      loading={loading}
      error={error}
    />
  );
}
