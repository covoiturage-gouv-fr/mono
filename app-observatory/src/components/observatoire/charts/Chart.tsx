"use client";

import Frame from "@/components/observatoire/Frame";
import { fr } from "@codegouvfr/react-dsfr";
import {
  ArcElement,
  BarElement,
  CategoryScale,
  ChartData,
  Chart as ChartJS,
  Filler,
  Legend,
  LinearScale,
  LineElement,
  Plugin,
  PointElement,
  Title,
  Tooltip,
} from "chart.js";
import ChartDataLabels from "chartjs-plugin-datalabels";
import { Bar, Doughnut, Line } from "react-chartjs-2";
import type { Marker } from "@/helpers/graph";
import { goalLinePlugin } from "./goalLinePlugin";
import { markersPlugin } from "./markersPlugin";
import styles from "./Chart.module.scss";

ChartJS.register(
  CategoryScale,
  LinearScale,
  BarElement,
  PointElement,
  LineElement,
  ArcElement,
  Filler,
  Title,
  Tooltip,
  Legend,
);

// Palette DSFR : bleu France en tête, puis teintes de contraste. Sert aussi bien
// pour colorer plusieurs séries que pour les parts d'un doughnut.
const PALETTE = ["#000091", "#6a6af4", "#b7a73f", "#e1000f", "#3182bd", "#9ecae1"];

export interface ChartSeries {
  label: string;
  data: number[];
  /** Couleur de la série (ligne / barre). */
  color?: string;
  /** Couleurs par point — doughnut uniquement (défaut : palette). */
  colors?: string[];
  fill?: boolean;
  /** Trait en pointillé (territoire de référence). */
  dashed?: boolean;
  /** Tracée en ligne par-dessus un graphique en barres. */
  line?: boolean;
  /** Config `chartjs-plugin-datalabels` propre à la série (opt-in). */
  datalabels?: unknown;
}

export interface ChartProps {
  title: string;
  kind?: "line" | "bar" | "doughnut";
  labels: string[];
  /** `number[]` = série unique sans libellé. */
  data: number[] | ChartSeries[];
  unit?: string;
  /** Affiche aussi l'unité sur les graduations de l'axe des ordonnées. */
  unitOnAxis?: boolean;
  formatValue?: (value: number) => string;
  height?: number;
  legend?: boolean;
  /** Ligne horizontale d'objectif (barres uniquement). */
  goal?: number;
  goalLabel?: string;
  /** Affiche la valeur au-dessus de chaque barre (séries courtes uniquement). */
  showValues?: boolean;
  /** Relie les points d'une ligne par-dessus les valeurs absentes (NaN). */
  spanGaps?: boolean;
  /** Traits verticaux sur des abscisses (mois comparés), avec leur légende. */
  markers?: Marker[];
  /** Nom de la première colonne du tableau de données (heures, mois, catégories…). */
  axe?: string;
  /** Affiche un bouton de téléchargement CSV des données passées. */
  download?: { data: unknown[]; filename: string };
  /** Paragraphe(s) d'introduction de la figcaption lecteur d'écran (1 par série). */
  srIntro?: string | string[];
  loading?: boolean;
  error?: unknown;
}

const toSeries = (data: number[] | ChartSeries[]): ChartSeries[] => {
  if (data.length === 0) return [];
  const first = data[0] as ChartSeries;
  const isSeriesArray =
    typeof first === "object" && first !== null && Array.isArray(first.data);
  const raw = isSeriesArray
    ? (data as ChartSeries[])
    : [{ label: "", data: data as number[] }];
  // L'API renvoie certaines valeurs en chaîne ("7111807") : on force le nombre.
  return raw.map((s) => ({ ...s, data: s.data.map(Number) }));
};

export default function Chart({
  title,
  kind = "bar",
  labels,
  data,
  unit,
  unitOnAxis = false,
  formatValue,
  height = 320,
  legend,
  goal,
  goalLabel,
  showValues = false,
  markers = [],
  spanGaps = false,
  axe = "Catégorie",
  download,
  srIntro,
  loading = false,
  error,
}: ChartProps) {
  const series = toSeries(data);
  const format =
    formatValue ??
    ((value: number) => {
      const n = value.toLocaleString("fr-FR", { maximumFractionDigits: 2 });
      return unit ? `${n} ${unit}` : n;
    });

  if (loading || error || series.every((s) => s.data.length === 0)) {
    if (error) console.error(`Chart "${title}" :`, error);
    return <Frame title={title} state={loading ? "loading" : error ? "error" : "empty"} />;
  }

  const showLegend = legend ?? series.length > 1;
  const drawn = markers
    .map((r) => ({ ...r, index: labels.indexOf(r.label) }))
    .filter((r) => r.index >= 0);
  const options = {
    responsive: true,
    maintainAspectRatio: false,
    plugins: {
      // Les étiquettes des repères occupent le haut du graphique : la légende passe dessous.
      legend: { display: showLegend, position: drawn.length ? ("bottom" as const) : ("top" as const) },
      goalLine: goal ? { value: goal, label: goalLabel } : { value: undefined },
      reperes: { markers: drawn },
    },
    // Place pour les étiquettes des repères au-dessus de la zone de tracé.
    // À droite aussi : le mois affiché est souvent le dernier point, son trait ne doit pas border le graphique.
    layout: drawn.length ? { padding: { top: 20, right: 24 } } : undefined,
    // Doughnut : pas d'axes. Sinon, seules les lignes horizontales de la grille (maquette GEN-846).
    scales:
      kind === "doughnut"
        ? undefined
        : {
            x: { grid: { display: false } },
            y: {
              ...(goal && { suggestedMax: goal * 1.05 }),
              ...(unitOnAxis && {
                ticks: { callback: (value: string | number) => format(Number(value)) },
              }),
            },
          },
  };

  const plugins: Plugin[] = [];
  if (showValues || series.some((s) => s.datalabels)) plugins.push(ChartDataLabels);
  if (goal) plugins.push(goalLinePlugin);
  // react-chartjs-2 ne relit pas `plugins` après la création du graphique : enregistré d'office,
  // sinon des repères qui n'apparaissent qu'après coup (libellés pas encore synchronisés) ne sont jamais tracés.
  if (kind !== "doughnut") plugins.push(markersPlugin);

  const datasets = series.map((s, i) => {
    const color = s.color ?? PALETTE[i % PALETTE.length];
    const asLine = kind === "line" || (kind === "bar" && s.line === true);
    const fill = s.fill ?? kind === "line";
    return {
      ...(kind === "bar" && s.line && { type: "line" as const, order: -1 }),
      label: s.label,
      data: s.data,
      // Doughnut : liseré blanc entre les parts (défaut Chart.js), pas la couleur de série.
      borderColor: kind === "doughnut" ? "#fff" : color,
      backgroundColor:
        kind === "doughnut"
          ? (s.colors ?? s.data.map((_, j) => PALETTE[j % PALETTE.length]))
          : asLine && fill
            ? `${color}33`
            : color,
      fill,
      borderDash: s.dashed ? [6, 4] : undefined,
      tension: 0.1,
      pointRadius: s.data.map((_, j) => (drawn.some((r) => r.index === j) ? 5 : 3)),
      spanGaps,
      datalabels:
        s.datalabels ??
        (showValues
          ? {
              anchor: "end",
              align: "end",
              font: { size: 10 },
              formatter: (value: number) => format(value),
            }
          : { display: false }),
    };
  });

  const chartData = { labels, datasets };
  const common = { options, plugins, "aria-hidden": true } as const;
  const intros = srIntro ? (Array.isArray(srIntro) ? srIntro : [srIntro]) : [];
  const table = {
    // Série unique sans libellé : la colonne prend l'unité.
    headers: [axe, ...series.map((sr) => (sr.label !== "" ? sr.label : (unit ?? "Valeur")))],
    rows: labels
      .map((label, j) => ({ label, values: series.map((sr) => sr.data[j]) }))
      .filter(({ values }) => !values.every(Number.isNaN))
      .map(({ label, values }) => [label, ...values.map(format)]),
  };

  return (
    <Frame
      title={title}
      table={table}
      download={download && { data: download.data as object[], filename: download.filename }}
    >
      {drawn.length > 0 && (
        <ul className={styles.legend} aria-hidden="true">
          {drawn.map((r) => (
            <li key={r.label}>
              <i style={{ borderTop: `2px ${r.dashed ? "dashed" : "solid"} ${r.color}` }} />
              {r.legend} ({r.caption})
            </li>
          ))}
        </ul>
      )}
      <figure className="graph-wrapper fr-m-0" style={{ height: `${height}px` }}>
        {kind === "line" ? (
          <Line {...common} data={chartData} />
        ) : kind === "doughnut" ? (
          <Doughnut {...common} data={chartData as ChartData<"doughnut">} />
        ) : (
          // Barres avec, au besoin, une série tracée en ligne (`type: "line"`) : graphique mixte.
          <Bar {...common} data={chartData as unknown as ChartData<"bar">} />
        )}
        <figcaption className={fr.cx("fr-sr-only")}>
          {intros.map((intro) => (
            <p key={intro}>{intro}</p>
          ))}
          {goal && (
            <p>
              {goalLabel ?? "Objectif"} : {format(goal)}
            </p>
          )}
          {drawn.length > 0 && (
            <p>Repères : {drawn.map((r) => `${r.legend.toLowerCase()}, ${r.label.toLowerCase()}`).join(" ; ")}.</p>
          )}
          <p>Les valeurs sont dans le tableau de données, sous le graphique.</p>
        </figcaption>
      </figure>
    </Frame>
  );
}