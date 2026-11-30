"use client";
import Cadre, { Tableau } from "@/components/observatoire/Cadre";
import Link from "next/link";
import { reperesEvolution } from "@/helpers/graph";
import { Comparaison, Filtres } from "@/helpers/territoireUrl";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";
import { fr } from "@codegouvfr/react-dsfr";
import Accordion from "@codegouvfr/react-dsfr/Accordion";
import DistanceGraph from "./graphs/DistanceGraph";
import FluxGraph from "./graphs/FluxGraph";
import OccupationGraph from "./graphs/OccupationGraph";
import RepartitionDistanceGraph from "./graphs/RepartitionDistanceGraph";
import RepartitionHoraireGraph from "./graphs/RepartitionHoraireGraph";
import AiresCovoiturageMap from "./maps/AiresMap";
import DensiteMap from "./maps/DensiteMap";
import FluxMap from "./maps/FluxMap";
import OccupationMap from "./maps/OccupationMap";
import BestFluxTable from "./tables/BestFluxTable";
import BestTerritoriesTable from "./tables/BestTerritoriesTable";
import ChargementDiffere from "@/components/observatoire/ChargementDiffere";
import ChiffresCles from "./ChiffresCles";
import IncitationsGraph from "./IncitationsGraph";
import styles from "./Dashboard.module.scss";

export interface VueProps {
  code: string;
  type: PerimeterType;
  mois: string;
  /** Mois, ou trimestre / semestre / année pour la vue Chiffres par période. */
  periode: string;
  comparaison: Comparaison | undefined;
  filtres: Filtres;
  /** Tableau tiré de la page CMS du glossaire ; absent si le CMS n'a pas répondu au build. */
  glossaire?: Tableau;
}

const Bloc = ({ children }: { children: React.ReactNode }) => (
  <div className={styles.bloc}>{children}</div>
);

export function PhotoDuMois(props: VueProps) {
  return (
    <>
      <ChiffresCles
        code={props.code}
        type={props.type}
        periode={props.mois}
        comparaison={props.comparaison}
        groupes={[{ ids: ["passagers", "personnesVehicule", "nouveaux"] }]}
      />
      <Bloc>
        <FluxGraph
          title="Évolution des trajets sur 24 mois"
          indic="journeys"
          jusqua={props.mois}
          reperes={reperesEvolution(props.mois)}
        />
      </Bloc>
      <Bloc>
        <DistanceGraph
          title="Évolution de la distance moyenne des trajets (en km)"
          jusqua={props.mois}
          reperes={reperesEvolution(props.mois)}
        />
      </Bloc>
      <Bloc>
        <OccupationGraph
          title="Évolution du taux d’occupation"
          indic="occupation_rate"
          jusqua={props.mois}
          reperes={reperesEvolution(props.mois)}
        />
      </Bloc>
    </>
  );
}

export function Chiffres(props: VueProps) {
  return (
    <>
      <ChiffresCles
        code={props.code}
        type={props.type}
        periode={props.periode}
        comparaison={props.comparaison}
        groupes={[
          { titre: "Volume", ids: ["passagers", "personnesVehicule", "co2"] },
          { titre: "Usagers", ids: ["primoConducteurs", "primoPassagers"] },
          { titre: "Trajet type", ids: ["distance", "duree", "interne"] },
        ]}
      />
      <Bloc>
        <RepartitionHoraireGraph title="Répartition horaire des trajets" />
      </Bloc>
      <Bloc>
        <RepartitionDistanceGraph title="Répartition des trajets par distance" />
      </Bloc>
      <Bloc>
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
      </Bloc>
    </>
  );
}

// Toutes les cartes l'une sous l'autre ; la maille s'applique aux flux et à l'occupation.
// Chargées à l'approche de l'écran : quatre cartes MapLibre et leurs appels d'API d'un coup pèsent trop.
const CARTES: [string, (props: { title: string }) => React.ReactNode][] = [
  ["Flux de covoiturage", FluxMap],
  ["Densité des départs et arrivées", DensiteMap],
  ["Taux d’occupation et nombre de véhicules partagés", OccupationMap],
  ["Aires de covoiturage", AiresCovoiturageMap],
];

export function Flux() {
  return (
    <>
      {CARTES.map(([title, Carte], i) => (
        <div key={title} className={i > 0 ? styles.bloc : undefined}>
          <ChargementDiffere title={title}>
            <Carte title={title} />
          </ChargementDiffere>
        </div>
      ))}
    </>
  );
}

export function Incitations() {
  return <IncitationsGraph title="Part des trajets par type d’incitateur" />;
}

export function Donnees(props: VueProps) {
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
      <Bloc>
        {props.glossaire ? (
          <Cadre title="Glossaire des indicateurs" tableau={props.glossaire} tableauSeul sansBordure />
        ) : (
          <Link className={fr.cx("fr-link")} href="/observatoire/glossaire-des-indicateurs/">
            Glossaire des indicateurs
          </Link>
        )}
      </Bloc>
    </>
  );
}
