import type { Tableau } from "@/components/observatoire/Cadre";
import {
  AiresCovoiturageDataInterface,
  FluxDataInterface,
  OccupationDataInterface,
} from "@/interfaces/observatoire/dataInterfaces";

// Équivalents texte des cartes (RGAA 1.x) : les mêmes données que la carte, triées.
// L'API renvoie certains nombres en chaîne, d'où les Number().

/** Au-delà, le tableau n'est plus lisible : le téléchargement donne les données complètes. */
export const PLAFOND_TABLEAU_CARTE = 100;

const plafonne = (headers: string[], rows: Tableau["rows"]): Tableau =>
  rows.length > PLAFOND_TABLEAU_CARTE
    ? { headers, rows: rows.slice(0, PLAFOND_TABLEAU_CARTE), total: rows.length }
    : { headers, rows };

export const tableauFlux = (data: FluxDataInterface[]): Tableau =>
  plafonne(
    ["Trajet", "Passagers transportés", "Distance parcourue (km)"],
    [...data]
      .sort((a, b) => Number(b.passengers) - Number(a.passengers))
      .map((d) => [`${d.ter_1} – ${d.ter_2}`, Number(d.passengers), Math.round(Number(d.distance))]),
  );

export const tableauOccupation = (data: OccupationDataInterface[]): Tableau =>
  plafonne(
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
  plafonne(
    ["Aire", "Commune", "Type", "Places"],
    [...data]
      .sort((a, b) => compare(a.com_lieu, b.com_lieu) || compare(a.nom_lieu, b.nom_lieu))
      .map((d) => [d.nom_lieu ?? "Sans nom", d.com_lieu ?? "Non renseignée", d.type ?? "", Number(d.nbre_pl)]),
  );
