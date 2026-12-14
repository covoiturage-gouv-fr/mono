"use client";
import Chart, { ChartSeries } from "@/components/observatoire/charts/Chart";
import { OBSERVATORY_API_URL } from "@/helpers/api";
import { behaviourEvolution, evolBehaviourUrl, formatPercent } from "@/helpers/behaviour";
import { CompareEntry, entryName } from "@/helpers/compare";
import { alignOn, curveReferences, MonthlySeries, monthlySeries, toIndex } from "@/helpers/comparedSeries";
import { Marker } from "@/helpers/graph";
import { DSFR_BLUE_FRANCE, MAP_CATEGORICAL } from "@/helpers/palettes";
import { useApi } from "@/hooks/useApi";
import { useCompareEntries } from "@/hooks/useCompareEntries";
import { BehaviourEvolDataInterface } from "@/interfaces/observatoire/dataInterfaces";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";

export type CurveId = "passagers" | "actifs" | "partReguliers" | "personnesVehicule";

type Rows = Record<string, unknown>[];

const evolUrl = (route: string, indic: string) => (code: string, type: PerimeterType, yearMonth: string) => {
  const [year, month] = yearMonth.split("-");
  const params = new URLSearchParams({ code, type, indic, year, month: String(Number(month)), until: yearMonth });
  return `${OBSERVATORY_API_URL}/${route}?${params}`;
};

const behaviour = (key: "active" | "regularShare") => (rows: Rows, yearMonth: string): MonthlySeries => {
  const evol = behaviourEvolution(rows as unknown as BehaviourEvolDataInterface[], yearMonth);
  return { labels: evol.labels, values: evol[key] };
};

const CURVES: Record<
  CurveId,
  {
    title: string;
    /** Un volume ne se compare qu'en indice 100 ; un taux se compare tel quel. */
    volume: boolean;
    unit?: string;
    percent?: boolean;
    intro: string;
    filename: string;
    url: (code: string, type: PerimeterType, yearMonth: string) => string;
    read: (rows: Rows, yearMonth: string) => MonthlySeries;
  }
> = {
  passagers: {
    title: "Passagers transportés sur 24 mois",
    volume: true,
    unit: "passagers",
    intro: "Passagers transportés chaque mois.",
    filename: "flux",
    url: evolUrl("evol-flux", "passengers"),
    read: (rows, yearMonth) => monthlySeries(rows, "passengers", yearMonth),
  },
  actifs: {
    title: "Covoitureurs actifs sur 24 mois",
    volume: true,
    unit: "covoitureurs",
    intro: "Personnes ayant fait au moins un trajet covoituré sur le territoire dans le mois.",
    filename: "actifs",
    url: (code, type, yearMonth) => evolBehaviourUrl(code, type, "any", yearMonth),
    read: behaviour("active"),
  },
  partReguliers: {
    title: "Part de réguliers sur 24 mois",
    volume: false,
    percent: true,
    intro: "Part des covoitureurs actifs du mois qui sont réguliers (au moins 4 jours actifs).",
    filename: "reguliers",
    url: (code, type, yearMonth) => evolBehaviourUrl(code, type, "any", yearMonth),
    read: behaviour("regularShare"),
  },
  personnesVehicule: {
    title: "Personnes par véhicule sur 24 mois",
    volume: false,
    intro: "Nombre moyen de personnes à bord, conducteur compris.",
    filename: "occupation",
    url: evolUrl("evol-occupation", "occupation_rate"),
    read: (rows, yearMonth) => monthlySeries(rows, "occupation_rate", yearMonth),
  },
};

/** Couleurs des références, en pointillé : lisibles par les daltoniens. */
const REFERENCE_COLORS = [MAP_CATEGORICAL[1], MAP_CATEGORICAL[5]];

const useCurve = (curve: CurveId, target: Pick<CompareEntry, "code" | "type"> | undefined, yearMonth: string) => {
  const spec = CURVES[curve];
  const { data, error, loading } = useApi<Rows>(target ? spec.url(target.code, target.type, yearMonth) : null);
  return { rows: data, series: data ? spec.read(data, yearMonth) : undefined, error, loading };
};

const formatIndex = (v: number) => v.toLocaleString("fr-FR", { maximumFractionDigits: 1 });

/**
 * Courbe sur 24 mois du territoire. Un taux est tracé avec la référence la plus proche et la France ;
 * un volume seul, ou en indice 100 avec ses références.
 */
export default function ComparedCurve(props: {
  code: string;
  type: PerimeterType;
  yearMonth: string;
  curve: CurveId;
  index: boolean;
  markers?: Marker[];
}) {
  const spec = CURVES[props.curve];
  const compared = !spec.volume || props.index;
  const entries = useCompareEntries(props.code, props.type, props.yearMonth);
  const refs = compared ? curveReferences(entries) : [];
  const own = useCurve(props.curve, props, props.yearMonth);
  const ref0 = useCurve(props.curve, refs[0], props.yearMonth);
  const ref1 = useCurve(props.curve, refs[1], props.yearMonth);

  const labels = own.series?.labels ?? [];
  const drawn = [
    { name: entries[0] ? entryName(entries[0]) : "Territoire", values: own.series?.values ?? [] },
    ...[ref0, ref1].flatMap((r, i) =>
      r.series && refs[i] ? [{ name: entryName(refs[i]), values: alignOn(labels, r.series) }] : [],
    ),
  ];
  const values = props.index ? toIndex(drawn.map((d) => d.values)) : drawn.map((d) => d.values);
  const base = props.index ? labels[values[0].findIndex((v) => !Number.isNaN(v))] : undefined;
  const alone = drawn.length === 1;

  const data: ChartSeries[] = drawn.map((d, i) => ({
    label: d.name,
    data: values[i],
    color: i === 0 ? DSFR_BLUE_FRANCE : REFERENCE_COLORS[i - 1],
    dashed: i > 0,
    fill: alone && !props.index,
  }));

  return (
    <Chart
      kind="line"
      title={props.index ? `${spec.title}, en indice 100` : spec.title}
      axe="Mois"
      markers={props.markers}
      labels={labels}
      data={data}
      legend={!alone}
      formatValue={props.index ? formatIndex : spec.percent ? formatPercent : undefined}
      unit={props.index ? undefined : spec.unit}
      unitOnAxis={!props.index && spec.percent}
      download={{ data: own.rows ?? [], filename: spec.filename }}
      srIntro={[
        spec.intro,
        ...(base ? [`Indice 100 en ${base.toLowerCase()} pour chaque territoire : 150 = moitié plus qu'à ce mois-là.`] : []),
      ]}
      loading={own.loading}
      error={own.error}
    />
  );
}
