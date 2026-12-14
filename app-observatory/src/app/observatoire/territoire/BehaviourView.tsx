"use client";
import Chart from "@/components/observatoire/charts/Chart";
import Frame from "@/components/observatoire/Frame";
import {
  behaviourEvolution,
  behaviourUrl,
  COHORT_MONTHS,
  cohortCurves,
  cohortMonthLabel,
  cohortsUrl,
  evolBehaviourUrl,
  formatPercent,
  hasCohorts,
  roleRow,
  SENIORITY_LABELS,
  seniorityShares,
} from "@/helpers/behaviour";
import { entryName } from "@/helpers/compare";
import { alignOn, curveReferences } from "@/helpers/comparedSeries";
import { isMasked } from "@/helpers/indicators";
import { DSFR_BLUE_FRANCE } from "@/helpers/palettes";
import { useCompareEntries } from "@/hooks/useCompareEntries";
import { useApi } from "@/hooks/useApi";
import {
  BehaviourDataInterface,
  BehaviourEvolDataInterface,
  CohortDataInterface,
} from "@/interfaces/observatoire/dataInterfaces";
import { fr } from "@codegouvfr/react-dsfr";
import KeyFigures, { MASKED_TEXT } from "./KeyFigures";
import { ViewBlock, ViewProps } from "./ViewSections";

// Même couleur pour un indicateur, pointillé pour la référence.
const EVOLUTION_COLORS = { regularShare: DSFR_BLUE_FRANCE, retention: "#6a6af4" };

function EvolutionGraph(props: ViewProps) {
  const role = props.filters.public;
  const { data, error, loading } = useApi<BehaviourEvolDataInterface[]>(
    evolBehaviourUrl(props.code, props.type, role, props.yearMonth),
  );
  const entries = useCompareEntries(props.code, props.type, props.yearMonth);
  const reference = curveReferences(entries)[0];
  const refData = useApi<BehaviourEvolDataInterface[]>(
    reference ? evolBehaviourUrl(reference.code, reference.type, role, props.yearMonth) : null,
  ).data;
  const evol = behaviourEvolution(data ?? [], props.yearMonth);
  const refEvol = refData && reference ? behaviourEvolution(refData, props.yearMonth) : undefined;
  const cohorts = hasCohorts(props.type);
  const indicators = [
    {
      key: "regularShare" as const,
      label: "Part de réguliers",
      intro: "Part des covoitureurs actifs du mois qui sont réguliers (au moins 4 jours actifs).",
    },
    ...(cohorts
      ? [
          {
            key: "retention" as const,
            label: "Rétention à 3 mois",
            intro: "Part des covoitureurs arrivés 3 mois plus tôt qui ont encore fait un trajet ce mois-ci.",
          },
        ]
      : []),
  ];
  const series = indicators.flatMap((ind) => [
    { label: ind.label, data: evol[ind.key], color: EVOLUTION_COLORS[ind.key], fill: false },
    ...(refEvol && reference
      ? [
          {
            label: `${ind.label}, ${entryName(reference)}`,
            data: alignOn(evol.labels, { labels: refEvol.labels, values: refEvol[ind.key] }),
            color: EVOLUTION_COLORS[ind.key],
            dashed: true,
            fill: false,
          },
        ]
      : []),
  ]);
  return (
    <Chart
      kind="line"
      title={
        cohorts
          ? "Évolution de la part de réguliers et de la rétention à 3 mois sur 24 mois"
          : "Évolution de la part de réguliers sur 24 mois"
      }
      axe="Mois"
      labels={evol.labels}
      data={series}
      formatValue={formatPercent}
      unitOnAxis
      download={{ data: data ?? [], filename: "comportements" }}
      srIntro={[
        ...indicators.map((i) => i.intro),
        ...(reference ? [`En pointillé, le même indicateur pour ${entryName(reference)}.`] : []),
      ]}
      loading={loading}
      error={error}
    />
  );
}

function CohortsGraph(props: ViewProps) {
  const { data, error, loading } = useApi<CohortDataInterface[]>(
    cohortsUrl(props.code, props.type, props.filters.public, props.yearMonth),
  );
  const curves = cohortCurves(data ?? [], props.yearMonth);
  return (
    <Chart
      kind="line"
      title="Rétention des covoitureurs arrivés sur le territoire"
      axe="Mois après l’arrivée"
      labels={COHORT_MONTHS.map(cohortMonthLabel)}
      data={curves.map((c) => ({ label: `${c.label} (${c.size.toLocaleString("fr-FR")})`, data: c.data, fill: false }))}
      formatValue={formatPercent}
      unitOnAxis
      spanGaps
      download={{ data: data ?? [], filename: "cohortes" }}
      srIntro={curves.map(
        (c) => `${c.label}, ${c.size.toLocaleString("fr-FR")} personnes : part encore active 1, 3, 6 et 12 mois après.`,
      )}
      loading={loading}
      error={error}
    />
  );
}

const SENIORITY_TITLE = "Covoitureurs actifs par ancienneté sur le territoire";

function SeniorityGraph(props: ViewProps) {
  const { data, error, loading } = useApi<BehaviourDataInterface[]>(
    behaviourUrl(props.code, props.type, props.yearMonth),
  );
  const row = roleRow(data, props.filters.public);
  if (row && isMasked(row)) {
    return (
      <Frame title={SENIORITY_TITLE}>
        <p className={fr.cx("fr-mb-0")}>{MASKED_TEXT}</p>
      </Frame>
    );
  }
  return (
    <Chart
      kind="bar"
      title={SENIORITY_TITLE}
      axe="Ancienneté"
      labels={SENIORITY_LABELS}
      data={row ? seniorityShares(row) : []}
      formatValue={formatPercent}
      unitOnAxis
      download={{ data: row ? [row] : [], filename: "anciennete" }}
      srIntro="Part des covoitureurs actifs du mois selon le temps écoulé depuis leur premier mois de covoiturage sur le territoire."
      loading={loading}
      error={error}
    />
  );
}

export default function BehaviourView(props: ViewProps) {
  return (
    <>
      <KeyFigures
        code={props.code}
        type={props.type}
        periodKey={props.yearMonth}
        comparison={props.comparison}
        role={props.filters.public}
        groups={[
          {
            title: "Fidélité",
            ids: hasCohorts(props.type) ? ["partReguliers", "retention3m"] : ["partReguliers"],
          },
          { title: "Arrivées", ids: ["primoCovoitureurs", "nouveauxTerritoire"] },
          // Indépendant du public choisi : rapporte les passagers aux conducteurs.
          { title: "Offre et demande", ids: ["equilibre"] },
        ]}
      />
      <ViewBlock>
        <EvolutionGraph {...props} />
      </ViewBlock>
      {hasCohorts(props.type) ? (
        <ViewBlock>
          <CohortsGraph {...props} />
        </ViewBlock>
      ) : (
        <div className={fr.cx("fr-callout", "fr-mt-3w")}>
          <p className={fr.cx("fr-callout__text")}>
            La rétention et les cohortes sont calculées à partir de l’EPCI : une commune compte trop peu de
            nouveaux arrivants chaque mois pour des courbes fiables.
          </p>
        </div>
      )}
      <ViewBlock>
        <SeniorityGraph {...props} />
      </ViewBlock>
    </>
  );
}
