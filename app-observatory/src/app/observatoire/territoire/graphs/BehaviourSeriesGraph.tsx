"use client";
import Chart from "@/components/observatoire/charts/Chart";
import { Marker } from "@/helpers/graph";
import { behaviourEvolution, evolBehaviourUrl, formatPercent } from "@/helpers/behaviour";
import { useApi } from "@/hooks/useApi";
import { BehaviourEvolDataInterface } from "@/interfaces/observatoire/dataInterfaces";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";

const SERIES = {
  active: {
    title: "Covoitureurs actifs sur 24 mois",
    label: "Covoitureurs actifs",
    intro: "Personnes ayant fait au moins un trajet covoituré sur le territoire dans le mois.",
  },
  regularShare: {
    title: "Part de réguliers sur 24 mois",
    label: "Part de réguliers",
    intro: "Part des covoitureurs actifs du mois qui sont réguliers (au moins 4 jours actifs).",
  },
} as const;

/** Une série de evol-behaviour (tous publics), arrêtée au mois affiché. */
export default function BehaviourSeriesGraph(props: {
  code: string;
  type: PerimeterType;
  yearMonth: string;
  series: keyof typeof SERIES;
  markers?: Marker[];
}) {
  const { data, error, loading } = useApi<BehaviourEvolDataInterface[]>(
    evolBehaviourUrl(props.code, props.type, "any", props.yearMonth),
  );
  const evol = behaviourEvolution(data ?? [], props.yearMonth);
  const spec = SERIES[props.series];
  const percent = props.series === "regularShare";
  return (
    <Chart
      kind="line"
      title={spec.title}
      axe="Mois"
      markers={props.markers}
      labels={evol.labels}
      data={[{ label: spec.label, data: evol[props.series], fill: false }]}
      formatValue={percent ? formatPercent : undefined}
      unit={percent ? undefined : "covoitureurs"}
      unitOnAxis={percent}
      download={{ data: data ?? [], filename: props.series === "active" ? "actifs" : "reguliers" }}
      srIntro={spec.intro}
      loading={loading}
      error={error}
    />
  );
}
