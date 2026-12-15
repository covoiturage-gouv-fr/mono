"use client";
import Frame, { DataTable } from "@/components/observatoire/Frame";
import Link from "next/link";
import { evolutionMarkers } from "@/helpers/graph";
import { Comparison, defaultMesh, Filters, meshLevelsFor } from "@/helpers/territoryUrl";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";
import { contourUrl } from "@/helpers/contour";
import { useApi } from "@/hooks/useApi";
import { useCompareEntries } from "@/hooks/useCompareEntries";
import type { Geometry } from "geojson";
import { fr } from "@codegouvfr/react-dsfr";
import Accordion from "@codegouvfr/react-dsfr/Accordion";
import { SegmentedControl, SegmentedControlProps } from "@codegouvfr/react-dsfr/SegmentedControl";
import { useState } from "react";
import ComparedCurve, { CurveId } from "./graphs/ComparedCurve";
import DistanceDistributionGraph from "./graphs/DistanceDistributionGraph";
import HourlyDistributionGraph from "./graphs/HourlyDistributionGraph";
import AiresCovoiturageMap from "./maps/AiresMap";
import DensityMap from "./maps/DensityMap";
import FluxMap from "./maps/FluxMap";
import EdgeFlowsMap from "./maps/EdgeFlowsMap";
import OccupationMap from "./maps/OccupationMap";
import PerHabitantMap, { PER_HABITANT_MEASURES, PerHabitantMeasure } from "./maps/PerHabitantMap";
import DeferredLoading from "@/components/observatoire/DeferredLoading";
import KeyFigures from "./KeyFigures";
import IncentivesGraph from "./IncentivesGraph";
import styles from "./Dashboard.module.scss";
import { filterLabels } from "./views";

export interface ViewProps {
  code: string;
  type: PerimeterType;
  yearMonth: string;
  /** Mois, ou trimestre / semestre / année pour la vue Trajets. */
  periodKey: string;
  comparison: Comparison | undefined;
  filters: Filters;
  /** Tableau tiré de la page CMS du glossaire ; absent si le CMS n'a pas répondu au build. */
  glossary?: DataTable;
  /** Lien vers la page d'un autre territoire, même vue et même période (descente d'échelle). */
  territoryLink: (code: string, type: PerimeterType) => string;
  /** Filtres choisis dans un bloc de la vue (maille des liaisons), gardés dans l'URL. */
  onFiltersChange: (filters: Filters) => void;
}

export const ViewBlock = ({ children }: { children: React.ReactNode }) => (
  <div className={styles.block}>{children}</div>
);

const CURVES: { id: CurveId; label: string; volume: boolean }[] = [
  { id: "passagers", label: "Passagers", volume: true },
  { id: "actifs", label: "Covoitureurs actifs", volume: true },
  { id: "partReguliers", label: "Part de réguliers", volume: false },
  { id: "personnesVehicule", label: "Personnes par véhicule", volume: false },
];

const segments = <T extends string>(options: { id: T; label: string }[], value: T, onChange: (id: T) => void) =>
  options.map(
    (o): SegmentedControlProps.SegmentWithoutIcon => ({
      label: o.label,
      nativeInputProps: { value: o.id, checked: value === o.id, onChange: () => onChange(o.id) },
    }),
  ) as SegmentedControlProps.Segments;

/** Une seule courbe sur 24 mois, dont on choisit l'indicateur ; un volume se compare en indice 100. */
function OverviewCurve(props: ViewProps) {
  const [curve, setCurve] = useState<CurveId>("passagers");
  const [display, setDisplay] = useState<"values" | "index">("values");
  const volume = CURVES.find((c) => c.id === curve)!.volume;
  const index = volume && display === "index";
  return (
    <>
      <div className={styles.curveControls}>
        <SegmentedControl legend="Évolution sur 24 mois" small segments={segments(CURVES, curve, setCurve)} />
        {volume && (
          <SegmentedControl
            legend="Affichage"
            small
            segments={segments(
              [
                { id: "values", label: "Valeurs" },
                { id: "index", label: "Indice 100" },
              ],
              display,
              setDisplay,
            )}
          />
        )}
      </div>
      <p className={fr.cx("fr-text--sm", "fr-mt-2w", "fr-mb-0")}>
        {index
          ? "Chaque territoire part de 100 au premier mois affiché : la courbe compare les évolutions, pas les volumes."
          : volume
            ? "Pour comparer l’évolution avec les territoires de référence, passer en indice 100."
            : "Le territoire, sa référence la plus proche et la France, en pointillé."}
      </p>
      <div className={fr.cx("fr-mt-2w")}>
        <ComparedCurve
          code={props.code}
          type={props.type}
          yearMonth={props.yearMonth}
          curve={curve}
          index={index}
          markers={evolutionMarkers(props.yearMonth)}
        />
      </div>
    </>
  );
}

export function MonthSnapshot(props: ViewProps) {
  return (
    <>
      <KeyFigures
        code={props.code}
        type={props.type}
        periodKey={props.yearMonth}
        comparison={props.comparison}
        groups={[
          {
            ids: [
              "passagers",
              "actifs",
              "personnesVehicule",
              "partReguliers",
              "co2",
              "passagersHab",
              "navetteurs",
            ],
          },
        ]}
      />
      <ViewBlock>
        <OverviewCurve {...props} />
      </ViewBlock>
    </>
  );
}

export function FiguresView(props: ViewProps) {
  const france = useCompareEntries(props.code, props.type, props.periodKey).find((e) => e.type === "country");
  return (
    <>
      <KeyFigures
        code={props.code}
        type={props.type}
        periodKey={props.periodKey}
        comparison={props.comparison}
        groups={[{ title: "Trajet type", ids: ["distance", "duree", "interne"] }]}
      />
      <ViewBlock>
        <HourlyDistributionGraph title="Répartition horaire des trajets" france={france} />
      </ViewBlock>
      <ViewBlock>
        <DistanceDistributionGraph title="Répartition des trajets par distance" france={france} />
      </ViewBlock>
    </>
  );
}

type Mesh = Filters["maille"];

/** Maille propre à un bloc : seulement les échelons plus fins que le territoire. */
function MeshControl(props: { legend: string; type: PerimeterType; value: Mesh; onChange: (mesh: Mesh) => void }) {
  const levels = meshLevelsFor(props.type);
  if (levels.length < 2) return null;
  return (
    <SegmentedControl
      legend={props.legend}
      small
      className={fr.cx("fr-mb-2w")}
      segments={
        levels.map(
          (m): SegmentedControlProps.SegmentWithoutIcon => ({
            label: filterLabels.maille.options[m],
            nativeInputProps: { value: m, checked: props.value === m, onChange: () => props.onChange(m) },
          }),
        ) as SegmentedControlProps.Segments
      }
    />
  );
}

interface Block {
  title: string;
  render: (contour: Geometry | null | undefined) => React.ReactNode;
}

// Blocs l'un sous l'autre, chargés à l'approche de l'écran : plusieurs cartes et leurs
// appels d'API d'un coup pèsent trop.
function Blocks({ code, type, blocks }: { code: string; type: PerimeterType; blocks: Block[] }) {
  const contour = useApi<Geometry>(contourUrl(code, type)).data;
  return (
    <>
      {blocks.map((b, i) => (
        <div key={b.title} className={i > 0 ? styles.block : undefined}>
          <DeferredLoading title={b.title}>{b.render(contour)}</DeferredLoading>
        </div>
      ))}
    </>
  );
}

export function Flux(props: ViewProps) {
  const links: Block = {
    title: "Liaisons les plus covoiturées",
    render: (c) => (
      <>
        <MeshControl
          legend="Liaisons entre"
          type={props.type}
          value={props.filters.maille}
          onChange={(maille) => props.onFiltersChange({ ...props.filters, maille })}
        />
        <FluxMap title="Liaisons les plus covoiturées" contour={c} />
      </>
    ),
  };
  const edges: Block = {
    title: "Trafic covoituré par tronçon de route",
    render: (c) => <EdgeFlowsMap title="Trafic covoituré par tronçon de route" contour={c} />,
  };

  // Au national, les liaisons entre territoires ne montrent qu'une partie du covoiturage (18 % entre
  // départements, octobre 2026) : les tronçons passent devant, comme pour une région.
  const blocks = props.type === "country" || props.type === "reg" ? [edges, links] : [links, edges];
  return <Blocks code={props.code} type={props.type} blocks={blocks} />;
}

export function Territories(props: ViewProps) {
  const [mesh, setMesh] = useState<Mesh>(defaultMesh(props.type));
  // EPCI par défaut : à la commune, le ratio s'envole sur les petites communes à zone d'emploi ou aire
  // de covoiturage. Commune pour un EPCI ou plus petit, où l'EPCI ne serait qu'un aplat.
  const [habitantMesh, setHabitantMesh] = useState<Mesh>(
    ["country", "reg", "dep"].includes(props.type) ? "epci" : "com",
  );
  const [measure, setMeasure] = useState<PerHabitantMeasure>("habitants");
  const measureLabel = PER_HABITANT_MEASURES.find((m) => m.id === measure)!.label;
  const blocks: Block[] = [
    {
      title: "Covoiturage rapporté à la population",
      render: (c) => (
        <>
          <div className={styles.curveControls}>
            <MeshControl legend="Territoires" type={props.type} value={habitantMesh} onChange={setHabitantMesh} />
            <SegmentedControl
              legend="Rapporté à"
              small
              className={fr.cx("fr-mb-2w")}
              segments={segments(
                [
                  { id: "habitants", label: "Habitants" },
                  { id: "navetteurs", label: "Actifs en voiture" },
                ],
                measure,
                setMeasure,
              )}
            />
          </div>
          <PerHabitantMap title={measureLabel} contour={c} observe={habitantMesh} measure={measure} />
        </>
      ),
    },
    {
      title: "Taux d’occupation et nombre de véhicules partagés",
      render: (c) => (
        <>
          <MeshControl legend="Territoires" type={props.type} value={mesh} onChange={setMesh} />
          <OccupationMap title="Taux d’occupation et nombre de véhicules partagés" contour={c} observe={mesh} />
        </>
      ),
    },
    {
      title: "Densité des départs et arrivées",
      render: (c) => <DensityMap title="Densité des départs et arrivées" contour={c} />,
    },
    {
      title: "Aires de covoiturage",
      render: (c) => <AiresCovoiturageMap title="Aires de covoiturage" contour={c} />,
    },
  ];
  return <Blocks code={props.code} type={props.type} blocks={blocks} />;
}

export function IncentivesView(props: ViewProps) {
  return (
    <>
      <KeyFigures
        code={props.code}
        type={props.type}
        periodKey={props.periodKey}
        comparison={props.comparison}
        groups={[{ ids: ["partIncites"] }]}
      />
      <ViewBlock>
        <IncentivesGraph title="Part des trajets selon qui finance l’incitation" />
      </ViewBlock>
    </>
  );
}

export function DataView(props: ViewProps) {
  return (
    <>
      <h3 className={fr.cx("fr-h5")}>À savoir avant de lire les chiffres</h3>
      <div className={fr.cx("fr-accordions-group")}>
        <Accordion label="Données issues des seules plateformes de covoiturage courte distance">
          Soit environ 4 % du covoiturage global selon l’enquête Mobilité des personnes 2022.
        </Accordion>
        <Accordion label="Données réactualisées après exclusion des trajets anormaux ou frauduleux">
          Un léger écart avec des analyses réalisées par le passé peut donc être constaté.
        </Accordion>
        <Accordion label="Seuils de diffusion">
          Les flux de moins de 10 passagers ne sont pas affichés. À la commune, quand un public compte moins de 10
          covoitureurs actifs dans le mois, seuls les actifs, les primo-covoitureurs et les trajets sont publiés.
        </Accordion>
        <Accordion label="Émissions de CO₂ évitées">
          Estimation à 195 g de CO₂ par kilomètre parcouru par un passager, en supposant qu’il aurait sinon roulé
          seul : c’est un ordre de grandeur, pas une mesure.
        </Accordion>
        <Accordion label="Territoires de référence et indicateurs par habitant">
          Chaque territoire est comparé à la maille qui le contient (EPCI, AOM seulement si elle couvre plus d’habitants
          que l’EPCI, département ou région) ; la distance et la durée, à la France. Les passagers pour 1 000 habitants
          rapportent les passagers de la période à la population municipale de l’Insee reprise par la dernière édition
          d’Admin Express (IGN) : l’édition 2026 porte les populations de référence 2023. L’équivalent navetteurs pour 1 000
          actifs en voiture convertit les trajets covoiturés du mois, conducteurs et passagers compris, en navetteurs, à
          raison de 40 trajets par mois (un aller-retour par jour ouvré), et les rapporte aux actifs résidents qui vont travailler en voiture (Insee,
          recensement 2023), sous réserve d’au moins 200 actifs en voiture. La même population sert pour toutes
          les périodes.
        </Accordion>
        <Accordion label="Fraîcheur">
          Les plateformes transmettent leurs trajets avec quelques semaines de délai ; un mois est publié une fois
          toutes les données reçues et contrôlées.
        </Accordion>
      </div>
      <ViewBlock>
        {props.glossary ? (
          <Frame title="Glossaire des indicateurs" table={props.glossary} tableOnly borderless />
        ) : (
          <Link className={fr.cx("fr-link")} href="/observatoire/glossaire-des-indicateurs/">
            Glossaire des indicateurs
          </Link>
        )}
      </ViewBlock>
    </>
  );
}
