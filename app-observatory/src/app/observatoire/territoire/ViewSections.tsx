"use client";
import Frame, { DataTable } from "@/components/observatoire/Frame";
import Link from "next/link";
import { evolutionMarkers } from "@/helpers/graph";
import { formatIndicatorValue, indicators } from "@/helpers/indicators";
import { Comparison, defaultMesh, Filters, meshLevelsFor } from "@/helpers/territoryUrl";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";
import { contourUrl } from "@/helpers/contour";
import { useApi } from "@/hooks/useApi";
import type { Geometry } from "geojson";
import { fr } from "@codegouvfr/react-dsfr";
import Accordion from "@codegouvfr/react-dsfr/Accordion";
import { SegmentedControl, SegmentedControlProps } from "@codegouvfr/react-dsfr/SegmentedControl";
import { useState } from "react";
import BehaviourSeriesGraph from "./graphs/BehaviourSeriesGraph";
import FluxGraph from "./graphs/FluxGraph";
import OccupationGraph from "./graphs/OccupationGraph";
import DistanceDistributionGraph from "./graphs/DistanceDistributionGraph";
import HourlyDistributionGraph from "./graphs/HourlyDistributionGraph";
import AiresCovoiturageMap from "./maps/AiresMap";
import DensityMap from "./maps/DensityMap";
import FluxMap from "./maps/FluxMap";
import EdgeFlowsMap from "./maps/EdgeFlowsMap";
import OccupationMap from "./maps/OccupationMap";
import PerHabitantMap from "./maps/PerHabitantMap";
import DeferredLoading from "@/components/observatoire/DeferredLoading";
import KeyFigures from "./KeyFigures";
import ComparedProfile from "./ComparedProfile";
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

type Curve = "passagers" | "actifs" | "partReguliers" | "personnesVehicule";

const CURVES: { id: Curve; label: string }[] = [
  { id: "passagers", label: "Passagers" },
  { id: "actifs", label: "Covoitureurs actifs" },
  { id: "partReguliers", label: "Part de réguliers" },
  { id: "personnesVehicule", label: "Personnes par véhicule" },
];

/** Une seule courbe sur 24 mois, dont on choisit l'indicateur. */
function OverviewCurve(props: ViewProps) {
  const [curve, setCurve] = useState<Curve>("passagers");
  const until = props.yearMonth;
  const markers = evolutionMarkers(until);
  return (
    <>
      <SegmentedControl
        legend="Évolution sur 24 mois"
        small
        segments={
          CURVES.map(
            (c): SegmentedControlProps.SegmentWithoutIcon => ({
              label: c.label,
              nativeInputProps: { value: c.id, checked: curve === c.id, onChange: () => setCurve(c.id) },
            }),
          ) as SegmentedControlProps.Segments
        }
      />
      <div className={fr.cx("fr-mt-2w")}>
        {curve === "passagers" && (
          <FluxGraph title="Passagers transportés sur 24 mois" indic="passengers" until={until} markers={markers} />
        )}
        {curve === "actifs" && <BehaviourSeriesGraph {...props} series="active" markers={markers} />}
        {curve === "partReguliers" && <BehaviourSeriesGraph {...props} series="regularShare" markers={markers} />}
        {curve === "personnesVehicule" && (
          <OccupationGraph
            title="Personnes par véhicule sur 24 mois"
            indic="occupation_rate"
            until={until}
            markers={markers}
          />
        )}
      </div>
    </>
  );
}

export function MonthSnapshot(props: ViewProps) {
  return (
    <>
      <ViewBlock>
        <ComparedProfile code={props.code} type={props.type} yearMonth={props.yearMonth} />
      </ViewBlock>
      <KeyFigures
        code={props.code}
        type={props.type}
        periodKey={props.yearMonth}
        comparison={props.comparison}
        groups={[{ ids: ["passagers", "actifs", "personnesVehicule", "partReguliers"] }]}
        note={(values) =>
          values.co2 !== undefined && (
            <p className={fr.cx("fr-text--sm", "fr-mt-2w", "fr-mb-0")}>
              Environ {formatIndicatorValue(values.co2, indicators.co2.format)} tonnes de CO₂ évitées sur la période :
              un ordre de grandeur, voir Données & méthode.
            </p>
          )
        }
      />
      <ViewBlock>
        <OverviewCurve {...props} />
      </ViewBlock>
    </>
  );
}

export function FiguresView(props: ViewProps) {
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
        <HourlyDistributionGraph title="Répartition horaire des trajets" />
      </ViewBlock>
      <ViewBlock>
        <DistanceDistributionGraph title="Répartition des trajets par distance" />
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
  const blocks: Block[] = [
    {
      title: "Passagers pour 1 000 habitants",
      render: (c) => (
        <>
          <MeshControl legend="Territoires" type={props.type} value={habitantMesh} onChange={setHabitantMesh} />
          <PerHabitantMap title="Passagers pour 1 000 habitants" contour={c} observe={habitantMesh} />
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
          Chaque territoire est comparé à ceux qui le contiennent : EPCI, AOM (seulement si elle couvre plus d’habitants
          que l’EPCI), département, région, France. La distance et la durée ne sont comparées qu’à la France. Les
          indicateurs pour 1 000 habitants rapportent les passagers et les covoitureurs actifs du mois à la population
          municipale de l’Insee reprise par la dernière édition d’Admin Express (IGN) : l’édition 2026 porte les
          populations de référence 2023. La même population sert pour toutes les périodes.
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
