import { FrIconClassName } from "@codegouvfr/react-dsfr";
import { Comparison, FilterId, Filters, ViewId } from "@/helpers/territoryUrl";

export type { ViewId as VueId };

export interface View {
  id: ViewId;
  label: string;
  icon: FrIconClassName;
  description: string;
  /** Bandeau de filtres (période, filtres propres à la vue). */
  filters: boolean;
  /** La vue affiche des variations : liste « Comparer à » et ligne « … par rapport à … ». */
  comparison: boolean;
  /** Comparaison sans choix dans l'URL. */
  defaultComparison: Comparison;
}

export const views: View[] = [
  {
    id: "mois",
    label: "Vue d’ensemble",
    icon: "fr-icon-dashboard-3-line",
    description: "Covoitureurs, passagers et évolution sur 24 mois",
    filters: true,
    comparison: true,
    defaultComparison: "precedente",
  },
  {
    id: "chiffres",
    label: "Trajets",
    icon: "fr-icon-calendar-line",
    description: "Trajet type, horaires et distances, par période",
    filters: true,
    comparison: true,
    defaultComparison: "precedente",
  },
  {
    id: "flux",
    label: "Flux",
    icon: "fr-icon-road-map-line",
    description: "Liaisons les plus covoiturées et routes empruntées",
    filters: true,
    comparison: false,
    defaultComparison: "precedente",
  },
  {
    id: "territoires",
    label: "Territoires",
    icon: "fr-icon-map-pin-2-line",
    description: "Taux d’occupation, départs et arrivées, aires de covoiturage",
    filters: true,
    comparison: false,
    defaultComparison: "precedente",
  },
  {
    id: "comportements",
    label: "Usagers",
    icon: "fr-icon-team-line",
    description: "Réguliers, fidélité, arrivées et ancienneté",
    filters: true,
    comparison: true,
    // Usagers très saisonniers (août, décembre) : le mois précédent trompe.
    defaultComparison: "1an",
  },
  {
    id: "incitations",
    label: "Incitations",
    icon: "fr-icon-money-euro-circle-line",
    description: "Trajets incités, financeurs, campagnes",
    filters: true,
    comparison: true,
    defaultComparison: "precedente",
  },
  {
    id: "donnees",
    label: "Données & méthode",
    icon: "fr-icon-information-line",
    description: "Téléchargements, fraîcheur, glossaire",
    filters: false,
    comparison: false,
    defaultComparison: "precedente",
  },
];

export const viewById = (id: ViewId): View => views.find((v) => v.id === id)!;

export const nextView = (id: ViewId): View => views[(views.findIndex((v) => v.id === id) + 1) % views.length];


export const filterLabels: { [K in FilterId]: { label: string; options: Record<Filters[K], string> } } = {
  maille: { label: "Maille", options: { com: "Communes", epci: "EPCI", aom: "AOM", dep: "Départements", reg: "Régions" } },
  public: { label: "Public", options: { any: "Tous les covoitureurs", driver: "Conducteurs", passenger: "Passagers" } },
};
