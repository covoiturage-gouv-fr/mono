"use client";
import Frame, { DataTable } from "@/components/observatoire/Frame";
import Link from "next/link";
import { evolutionMarkers } from "@/helpers/graph";
import { formatIndicatorValue, indicators } from "@/helpers/indicators";
import { Comparison, Filters } from "@/helpers/territoryUrl";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";
import type { TerritoryMapProps } from "@/interfaces/observatoire/componentsInterfaces";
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
import BestFluxTable from "./tables/BestFluxTable";
import BestTerritoriesTable from "./tables/BestTerritoriesTable";
import DeferredLoading from "@/components/observatoire/DeferredLoading";
import KeyFigures from "./KeyFigures";
import IncentivesGraph from "./IncentivesGraph";
import styles from "./Dashboard.module.scss";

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
      <ViewBlock>
        <div className={fr.cx("fr-grid-row", "fr-grid-row--gutters")}>
          <div className={fr.cx("fr-col-12", "fr-col-lg-6")}>
            <BestFluxTable title="Top 10 des trajets les plus covoiturés" limit={10} />
          </div>
          {/* Une commune ne contient pas d'autres communes : l'API répond 400. */}
          {props.type !== "com" && (
            <div className={fr.cx("fr-col-12", "fr-col-lg-6")}>
              <BestTerritoriesTable
                title="Top 10 des communes (sur l’année civile)"
                limit={10}
                link={(code) => props.territoryLink(code, "com")}
              />
            </div>
          )}
        </div>
      </ViewBlock>
    </>
  );
}

// Toutes les cartes l'une sous l'autre ; la maille s'applique aux flux et à l'occupation.
// Chargées à l'approche de l'écran : quatre cartes MapLibre et leurs appels d'API d'un coup pèsent trop.
const MAPS: [string, (props: TerritoryMapProps) => React.ReactNode][] = [
  ["Flux de covoiturage", FluxMap],
  ["Densité des départs et arrivées", DensityMap],
  ["Taux d’occupation et nombre de véhicules partagés", OccupationMap],
  ["Aires de covoiturage", AiresCovoiturageMap],
];

const EDGE_MAP: (typeof MAPS)[number] = ["Trafic covoituré par tronçon de route", EdgeFlowsMap];

// Au national, les flux entre territoires ne montrent qu'une partie du covoiturage (18 % entre
// départements, octobre 2026) et dessinent des trajets de centre à centre qui n'existent pas :
// la carte des tronçons les remplace. Pour une région, elle passe devant ; ailleurs, après les flux.
const mapsFor = (type: PerimeterType) => {
  if (type === "country") return [EDGE_MAP, ...MAPS.filter(([, m]) => m !== FluxMap)];
  if (type === "reg") return [EDGE_MAP, ...MAPS];
  return [MAPS[0], EDGE_MAP, ...MAPS.slice(1)];
};

export function Flux(props: ViewProps) {
  const contour = useApi<Geometry>(contourUrl(props.code, props.type)).data;
  return (
    <>
      {mapsFor(props.type).map(([title, MapComponent], i) => (
        <div key={title} className={i > 0 ? styles.block : undefined}>
          <DeferredLoading title={title}>
            <MapComponent title={title} contour={contour} />
          </DeferredLoading>
        </div>
      ))}
    </>
  );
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
