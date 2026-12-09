"use client";
import Frame, { DataTable } from "@/components/observatoire/Frame";
import Link from "next/link";
import { evolutionMarkers } from "@/helpers/graph";
import { Comparison, Filters } from "@/helpers/territoryUrl";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";
import { fr } from "@codegouvfr/react-dsfr";
import Accordion from "@codegouvfr/react-dsfr/Accordion";
import DistanceGraph from "./graphs/DistanceGraph";
import FluxGraph from "./graphs/FluxGraph";
import OccupationGraph from "./graphs/OccupationGraph";
import DistanceDistributionGraph from "./graphs/DistanceDistributionGraph";
import HourlyDistributionGraph from "./graphs/HourlyDistributionGraph";
import AiresCovoiturageMap from "./maps/AiresMap";
import DensityMap from "./maps/DensityMap";
import FluxMap from "./maps/FluxMap";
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
  /** Mois, ou trimestre / semestre / année pour la vue Chiffres par période. */
  periodKey: string;
  comparison: Comparison | undefined;
  filters: Filters;
  /** Tableau tiré de la page CMS du glossaire ; absent si le CMS n'a pas répondu au build. */
  glossary?: DataTable;
}

export const ViewBlock = ({ children }: { children: React.ReactNode }) => (
  <div className={styles.block}>{children}</div>
);

export function MonthSnapshot(props: ViewProps) {
  return (
    <>
      <KeyFigures
        code={props.code}
        type={props.type}
        periodKey={props.yearMonth}
        comparison={props.comparison}
        groups={[{ ids: ["passagers", "personnesVehicule", "primoCovoitureurs"] }]}
      />
      <ViewBlock>
        <FluxGraph
          title="Évolution des trajets sur 24 mois"
          indic="journeys"
          until={props.yearMonth}
          markers={evolutionMarkers(props.yearMonth)}
        />
      </ViewBlock>
      <ViewBlock>
        <DistanceGraph
          title="Évolution de la distance moyenne des trajets (en km)"
          until={props.yearMonth}
          markers={evolutionMarkers(props.yearMonth)}
        />
      </ViewBlock>
      <ViewBlock>
        <OccupationGraph
          title="Évolution du taux d’occupation"
          indic="occupation_rate"
          until={props.yearMonth}
          markers={evolutionMarkers(props.yearMonth)}
        />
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
        groups={[
          { title: "Volume", ids: ["passagers", "personnesVehicule", "co2"] },
          { title: "Usagers", ids: ["primoCovoitureurs", "primoConducteurs", "primoPassagers"] },
          { title: "Trajet type", ids: ["distance", "duree", "interne"] },
        ]}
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
              <BestTerritoriesTable title="Top 10 des communes (sur l’année civile)" limit={10} />
            </div>
          )}
        </div>
      </ViewBlock>
    </>
  );
}

// Toutes les cartes l'une sous l'autre ; la maille s'applique aux flux et à l'occupation.
// Chargées à l'approche de l'écran : quatre cartes MapLibre et leurs appels d'API d'un coup pèsent trop.
const MAPS: [string, (props: { title: string }) => React.ReactNode][] = [
  ["Flux de covoiturage", FluxMap],
  ["Densité des départs et arrivées", DensityMap],
  ["Taux d’occupation et nombre de véhicules partagés", OccupationMap],
  ["Aires de covoiturage", AiresCovoiturageMap],
];

export function Flux() {
  return (
    <>
      {MAPS.map(([title, MapComponent], i) => (
        <div key={title} className={i > 0 ? styles.block : undefined}>
          <DeferredLoading title={title}>
            <MapComponent title={title} />
          </DeferredLoading>
        </div>
      ))}
    </>
  );
}

export function IncentivesView() {
  return <IncentivesGraph title="Part des trajets par type d’incitateur" />;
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
