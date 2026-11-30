import type { Tableau } from "@/components/observatoire/Cadre";
import {
  AiresCovoiturageDataInterface,
  FluxDataInterface,
  OccupationDataInterface,
} from "@/interfaces/observatoire/dataInterfaces";

// Équivalents texte des cartes (RGAA 1.x) : les mêmes données que la carte, triées.
// L'API renvoie certains nombres en chaîne, d'où les Number().

export const tableauFlux = (data: FluxDataInterface[]): Tableau => ({
  headers: ["Trajet", "Passagers transportés", "Distance parcourue (km)"],
  rows: [...data]
    .sort((a, b) => Number(b.passengers) - Number(a.passengers))
    .map((d) => [`${d.ter_1} – ${d.ter_2}`, Number(d.passengers), Math.round(Number(d.distance))]),
});

export const tableauOccupation = (data: OccupationDataInterface[]): Tableau => ({
  headers: ["Territoire", "Véhicules partagés", "Taux d’occupation"],
  rows: [...data]
    .sort((a, b) => Number(b.journeys) - Number(a.journeys))
    .map((d) => [
      d.libelle,
      Number(d.journeys),
      Number(d.occupation_rate).toLocaleString("fr-FR", { maximumFractionDigits: 2 }),
    ]),
});

// Valeurs absentes (null dans la base des aires) triées en dernier.
const compare = (a: string | null, b: string | null) =>
  a === null || b === null ? Number(a === null) - Number(b === null) : a.localeCompare(b, "fr");

export const tableauAires = (data: AiresCovoiturageDataInterface[]): Tableau => ({
  headers: ["Aire", "Commune", "Type", "Places"],
  rows: [...data]
    .sort((a, b) => compare(a.com_lieu, b.com_lieu) || compare(a.nom_lieu, b.nom_lieu))
    .map((d) => [d.nom_lieu ?? "Sans nom", d.com_lieu ?? "Non renseignée", d.type ?? "", Number(d.nbre_pl)]),
});
