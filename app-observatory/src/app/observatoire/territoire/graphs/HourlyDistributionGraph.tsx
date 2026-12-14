import Chart, { ChartSeries } from "@/components/observatoire/charts/Chart";
import { formatPercent } from "@/helpers/behaviour";
import { CompareEntry } from "@/helpers/compare";
import { shares } from "@/helpers/comparedSeries";
import { useObservatoryData } from "@/hooks/useObservatoryData";
import { Hour } from "@/interfaces/observatoire/Perimeter";
import { HourlyDistributionDataInterface } from "@/interfaces/observatoire/dataInterfaces";

const LABELS = Array.from({ length: 24 }, (_, h) => `${h}h`);

// Complète la série sur les 24 heures (0 quand l'heure est absente).
const fillHours = (hours: Hour[]): number[] => {
  const byHour = new Map(hours.map((h) => [h.hour, h.journeys]));
  return Array.from({ length: 24 }, (_, h) => byHour.get(h) ?? 0);
};

const hoursFor = (data: HourlyDistributionDataInterface[] | undefined, direction: string) =>
  shares(fillHours(data?.find((d) => d.direction === direction)?.hours ?? []));

/** Part des trajets par heure ; `france` : la France en ligne par-dessus (absente au national). */
export default function HourlyDistributionGraph({ title, france }: { title: string; france?: CompareEntry }) {
  const { data, error, loading, type } = useObservatoryData<HourlyDistributionDataInterface[]>("journeys-by-hours");
  const national = type === "country";
  const reference = useObservatoryData<HourlyDistributionDataInterface[]>(
    "journeys-by-hours",
    [],
    national ? null : (france ?? null),
  ).data;

  const series: ChartSeries[] = !data?.length
    ? []
    : national
      ? [{ label: "Tout sens confondus", data: hoursFor(data, "both"), color: "rgba(106, 106, 244, 0.8)" }]
      : [
          { label: "Origine", data: hoursFor(data, "from"), color: "rgba(106, 106, 244, 0.8)" },
          { label: "Destination", data: hoursFor(data, "to"), color: "rgba(183, 167, 63, 0.8)" },
          ...(reference?.length
            ? [{ label: "France", data: hoursFor(reference, "both"), color: "#3a3a3a", line: true, dashed: true }]
            : []),
        ];

  return (
    <Chart
      kind="bar"
      title={title}
      axe="Heure"
      labels={LABELS}
      data={series}
      formatValue={formatPercent}
      unitOnAxis
      height={350}
      legend={!national}
      srIntro={series.map((s) => `Part des trajets par heure — ${s.label.toLowerCase()}`)}
      download={{ data: data ?? [], filename: "repartition_horaire" }}
      loading={loading}
      error={error}
    />
  );
}
