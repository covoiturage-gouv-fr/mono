"use client";
import Chart from "@/components/observatoire/charts/Chart";
import {
  behaviourEvolution,
  behaviourUrl,
  COHORT_POINTS,
  cohortCurves,
  cohortPointLabel,
  cohortsUrl,
  evolBehaviourUrl,
  hasCohorts,
  roleRow,
  SENIORITY_LABELS,
  seniorityDistribution,
} from "@/helpers/behaviour";
import { useApi } from "@/hooks/useApi";
import {
  BehaviourDataInterface,
  BehaviourEvolDataInterface,
  CohortDataInterface,
} from "@/interfaces/observatoire/dataInterfaces";
import { fr } from "@codegouvfr/react-dsfr";
import KeyFigures from "./KeyFigures";
import { ViewProps } from "./ViewSections";
import styles from "./Dashboard.module.scss";

const ViewBlock = ({ children }: { children: React.ReactNode }) => (
  <div className={styles.block}>{children}</div>
);

const percent = (v: number) => `${v.toLocaleString("fr-FR", { maximumFractionDigits: 1 })} %`;

function EvolutionGraph(props: ViewProps) {
  const role = props.filters.public;
  const { data, error, loading } = useApi<BehaviourEvolDataInterface[]>(
    evolBehaviourUrl(props.code, props.type, role),
  );
  const evol = behaviourEvolution(data ?? [], props.yearMonth);
  const series = [
    {
      label: "Part de réguliers",
      data: evol.regularShare,
      intro: "Part des covoitureurs actifs du mois qui sont réguliers (au moins 4 jours actifs).",
    },
    ...(hasCohorts(props.type)
      ? [
          {
            label: "Rétention à 3 mois",
            data: evol.retention,
            intro: "Part des covoitureurs arrivés 3 mois plus tôt qui ont encore fait un trajet ce mois-ci.",
          },
        ]
      : []),
  ];
  return (
    <Chart
      kind="line"
      title="Évolution de la fidélité sur 24 mois"
      axe="Mois"
      labels={evol.labels}
      data={series.map(({ label, data }) => ({ label, data, fill: false }))}
      formatValue={percent}
      unitOnAxis
      download={{ data: data ?? [], filename: "comportements" }}
      srIntro={series.map((s) => s.intro)}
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
      labels={COHORT_POINTS.map(cohortPointLabel)}
      data={curves.map((c) => ({ label: `${c.label} (${c.size.toLocaleString("fr-FR")})`, data: c.data, fill: false }))}
      formatValue={percent}
      unitOnAxis
      download={{ data: data ?? [], filename: "cohortes" }}
      srIntro={curves.map(
        (c) => `${c.label}, ${c.size.toLocaleString("fr-FR")} personnes : part encore active 1, 3, 6 et 12 mois après.`,
      )}
      loading={loading}
      error={error}
    />
  );
}

function SeniorityGraph(props: ViewProps) {
  const { data, error, loading } = useApi<BehaviourDataInterface[]>(
    behaviourUrl(props.code, props.type, props.yearMonth),
  );
  const row = roleRow(data, props.filters.public);
  return (
    <Chart
      kind="bar"
      title="Covoitureurs actifs par ancienneté sur le territoire"
      axe="Ancienneté"
      labels={SENIORITY_LABELS}
      data={row ? seniorityDistribution(row) : []}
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
        source={{ kind: "behaviour", role: props.filters.public }}
        groups={[
          { title: "Usagers", ids: ["actifs", "reguliers", "partReguliers", "trajetsMedians"] },
          {
            title: "Fidélité",
            ids: hasCohorts(props.type)
              ? ["retention3m", "partTrajetsReguliers", "ancienneteMediane"]
              : ["partTrajetsReguliers", "ancienneteMediane"],
          },
          { title: "Arrivées", ids: ["primoCovoitureurs", "nouveauxTerritoire"] },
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
            nouveaux covoitureurs chaque mois pour des courbes fiables.
          </p>
        </div>
      )}
      <ViewBlock>
        <SeniorityGraph {...props} />
      </ViewBlock>
    </>
  );
}
