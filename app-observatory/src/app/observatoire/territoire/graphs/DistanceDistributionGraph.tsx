import Chart, { ChartSeries } from "@/components/observatoire/charts/Chart";
import { formatPercent } from "@/helpers/behaviour";
import { CompareEntry } from "@/helpers/compare";
import { shares } from "@/helpers/comparedSeries";
import { DSFR_BLUE_FRANCE } from "@/helpers/palettes";
import { useObservatoryData } from "@/hooks/useObservatoryData";
import { DistributionDistanceDataInterface } from "@/interfaces/observatoire/dataInterfaces";

const LABELS = ["< 10 km", "10-20 km", "20-30 km", "30-40 km", "40-50 km", "> 50 km"];

const distances = (data: DistributionDistanceDataInterface[] | undefined) =>
  shares(data?.find((d) => d.direction === "both")?.distances.map((d) => d.journeys) ?? []);

/** Part des trajets par tranche de distance ; `france` : la France à côté (absente au national). */
export default function DistanceDistributionGraph({ title, france }: { title: string; france?: CompareEntry }) {
  const { data, error, loading, type } = useObservatoryData<DistributionDistanceDataInterface[]>(
    "journeys-by-distances",
    ["direction=both"],
  );
  const national = type === "country";
  const reference = useObservatoryData<DistributionDistanceDataInterface[]>(
    "journeys-by-distances",
    ["direction=both"],
    national ? null : (france ?? null),
  ).data;

  const own = distances(data);
  const series: ChartSeries[] = [
    { label: national ? "France" : "Ce territoire", data: own, color: DSFR_BLUE_FRANCE },
    ...(!national && reference?.length ? [{ label: "France", data: distances(reference), color: "#929292" }] : []),
  ];

  return (
    <Chart
      kind="bar"
      title={title}
      axe="Distance"
      labels={LABELS}
      data={own.length ? series : []}
      formatValue={formatPercent}
      unitOnAxis
      height={350}
      legend={series.length > 1}
      srIntro="Part des trajets par tranche de distance (tout sens confondus)"
      download={{ data: data ?? [], filename: "repartition_distance" }}
      loading={loading}
      error={error}
    />
  );
}
