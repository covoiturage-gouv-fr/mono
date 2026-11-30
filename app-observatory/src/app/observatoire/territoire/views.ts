import { FrIconClassName } from "@codegouvfr/react-dsfr";
import { FiltreId, Filtres, VueId } from "@/helpers/territoireUrl";

export type { VueId };

export interface Vue {
  id: VueId;
  label: string;
  icon: FrIconClassName;
  description: string;
  /** Bandeau de filtres (période, filtres propres à la vue). */
  filtres: boolean;
  /** La vue affiche des variations : liste « Comparer à » et ligne « … par rapport à … ». */
  comparaison: boolean;
}

export const vues: Vue[] = [
  {
    id: "mois",
    label: "Photo du mois",
    icon: "fr-icon-dashboard-3-line",
    description: "Dernier mois consolidé et évolution sur 24 mois",
    filtres: false,
    comparaison: true,
  },
  {
    id: "chiffres",
    label: "Chiffres par période",
    icon: "fr-icon-calendar-line",
    description: "Indicateurs, horaires, distances, top 10",
    filtres: true,
    comparaison: true,
  },
  {
    id: "flux",
    label: "Territoire & flux",
    icon: "fr-icon-road-map-line",
    description: "Cartes des flux, de la densité, de l’occupation et des aires",
    filtres: true,
    comparaison: false,
  },
  {
    id: "incitations",
    label: "Incitations",
    icon: "fr-icon-money-euro-circle-line",
    description: "Trajets incités, financeurs, campagnes",
    filtres: true,
    comparaison: false,
  },
  {
    id: "donnees",
    label: "Données & méthode",
    icon: "fr-icon-information-line",
    description: "Téléchargements, fraîcheur, glossaire",
    filtres: false,
    comparaison: false,
  },
];

export const vueById = (id: VueId): Vue => vues.find((v) => v.id === id)!;

export const nextVue = (id: VueId): Vue => vues[(vues.findIndex((v) => v.id === id) + 1) % vues.length];


export const filtresLabels: { [K in FiltreId]: { label: string; options: Record<Filtres[K], string> } } = {
  maille: { label: "Maille", options: { com: "Communes", epci: "EPCI", aom: "AOM", dep: "Départements", reg: "Régions" } },
};
