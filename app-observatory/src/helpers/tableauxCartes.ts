import type { Tableau } from "@/components/observatoire/Cadre";
import { AnalyseInterface } from "@/interfaces/observatoire/helpersInterfaces";
import { getLegendClasses } from "@/helpers/analyse";
import {
  AiresCovoiturageDataInterface,
  DensiteDataInterface,
  FluxDataInterface,
  OccupationDataInterface,
} from "@/interfaces/observatoire/dataInterfaces";

// Équivalents texte des cartes (RGAA 1.x) : les mêmes données que la carte, triées.
// L'API renvoie certains nombres en chaîne, d'où les Number().

const tableau = (headers: string[], rows: Tableau["rows"]): Tableau => ({ headers, rows });

export const tableauFlux = (data: FluxDataInterface[]): Tableau =>
  tableau(
    ["Trajet", "Passagers transportés", "Distance parcourue (km)"],
    [...data]
      .sort((a, b) => Number(b.passengers) - Number(a.passengers))
      .map((d) => [`${d.ter_1} – ${d.ter_2}`, Number(d.passengers), Math.round(Number(d.distance))]),
  );

export const tableauOccupation = (data: OccupationDataInterface[]): Tableau =>
  tableau(
    ["Territoire", "Véhicules partagés", "Taux d’occupation"],
    [...data]
      .sort((a, b) => Number(b.journeys) - Number(a.journeys))
      .map((d) => [
        d.libelle,
        Number(d.journeys),
        Number(d.occupation_rate).toLocaleString("fr-FR", { maximumFractionDigits: 2 }),
      ]),
  );

// Valeurs absentes (null dans la base des aires) triées en dernier.
const compare = (a: string | null, b: string | null) =>
  a === null || b === null ? Number(a === null) - Number(b === null) : a.localeCompare(b, "fr");

export const tableauAires = (data: AiresCovoiturageDataInterface[]): Tableau =>
  tableau(
    ["Aire", "Commune", "Type", "Places"],
    [...data]
      .sort((a, b) => compare(a.com_lieu, b.com_lieu) || compare(a.nom_lieu, b.nom_lieu))
      .map((d) => [d.nom_lieu ?? "Sans nom", d.com_lieu ?? "Non renseignée", d.type ?? "", Number(d.nbre_pl)]),
  );

// Des milliers de mailles sans nom : on décrit la répartition par classe de la légende, ce que montre la carte.
export const tableauDensite = (data: DensiteDataInterface[], analyse: AnalyseInterface[]): Tableau => {
  const total = data.reduce((s, d) => s + d.count, 0);
  const libelles = getLegendClasses(analyse, "interval");
  return tableau(
    ["Départs et arrivées par maille", "Nombre de mailles", "Part des départs et arrivées"],
    analyse.map((c, i) => {
      const mailles = data.filter((d) => d.count >= c.val && d.count <= (c.max ?? Infinity));
      const somme = mailles.reduce((s, d) => s + d.count, 0);
      return [libelles[i].val, mailles.length, `${Math.round((100 * somme) / total)} %`];
    }),
  );
};
