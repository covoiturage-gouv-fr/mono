import { Geometry } from "geojson";
import {
  Direction,
  Distance,
  Hour,
  INSEECode,
  PerimeterLabel,
  PerimeterType,
} from "./Perimeter";

export interface KeyFiguresDataInterface {
  territory: INSEECode;
  l_territory: PerimeterLabel;
  passengers: number;
  distance: number;
  duration: number;
  journeys: number;
  /** Trajets conducteurs ; absent d'une API antérieure. */
  trips?: number;
  intra_journeys: number;
  occupation_rate: number;
  new_drivers: number;
  new_passengers: number;
  /** Primo tous rôles : un usager primo conducteur et passager ne compte qu'une fois. */
  new_users?: number | null;
  /** Trajets ayant reçu au moins une incitation. */
  has_incentive?: number;
  direction: Direction;
}

export type BehaviourRole = "any" | "driver" | "passenger";

/** Ligne de /observatory/behaviour (un rôle, un mois). Commune sous 10 actifs : détail par usager à null. */
export interface BehaviourDataInterface {
  year: number;
  month: number;
  type: string;
  code: string;
  libelle: string | null;
  role: BehaviourRole;
  active_users: number;
  new_users: number;
  new_territory_users: number | null;
  regular_users: number | null;
  carpools: number;
  regular_carpools: number | null;
  carpools_q1: number | null;
  carpools_median: number | null;
  carpools_q3: number | null;
  seniority_median_months: number | null;
  seniority_lt_3m: number | null;
  seniority_3_6m: number | null;
  seniority_6_12m: number | null;
  seniority_12_24m: number | null;
  seniority_24m_plus: number | null;
  cohort_3m_size: number | null;
  cohort_3m_retained: number | null;
  retention_3m: number | string | null;
}

/** Ligne de /observatory/evol-behaviour (un rôle, un mois). */
export type BehaviourEvolDataInterface = Pick<
  BehaviourDataInterface,
  | "year"
  | "month"
  | "active_users"
  | "new_users"
  | "new_territory_users"
  | "regular_users"
  | "carpools"
  | "regular_carpools"
  | "carpools_median"
  | "seniority_median_months"
  | "retention_3m"
>;

/** Ligne de /observatory/cohorts : une cohorte, k mois après son arrivée. */
export interface CohortDataInterface {
  cohort_year: number;
  cohort_month: number;
  k: number;
  year: number;
  month: number;
  cohort_size: number;
  retained_users: number;
  retention: number | string | null;
}

export interface LastFluxDataInterface {
  year: number;
  month: number;
}

export interface FluxDataInterface {
  ter_1: INSEECode;
  lng_1: number;
  lat_1: number;
  ter_2: INSEECode;
  lng_2: number;
  lat_2: number;
  passengers: number;
  /** Trajets conducteurs ; absent d'une API antérieure. */
  trips?: number;
  distance: number;
  duration: number;
  /** Actifs INSEE allant travailler en voiture sur la liaison ; null hors recensement. */
  car_workers?: number | null;
}

export interface DensityDataInterface {
  hex: string;
  count: number;
}

export interface OccupationDataInterface {
  code: INSEECode;
  libelle: PerimeterLabel;
  journeys: number;
  /** Trajets conducteurs ; absent d'une API antérieure. */
  trips?: number;
  has_incentive?: number;
  occupation_rate: number;
  /** Actifs résidents allant travailler en voiture (INSEE) ; null hors recensement. */
  car_workers?: number | null;
  /** Population municipale (dernière édition d'Admin Express) ; null pour un territoire étranger. */
  pop: number | null;
  geom: Geometry;
}

export interface AiresCovoiturageDataInterface {
  id_lieu: string;
  nom_lieu: string;
  com_lieu: string;
  type: string;
  date_maj: Date;
  nbre_pl: number;
  nbre_pmr: number;
  duree: number;
  horaires: string;
  proprio: string;
  lumiere: boolean;
  geom: Geometry;
}

export interface TerritoryListInterface {
  territory: INSEECode;
  l_territory: PerimeterLabel;
  type: PerimeterType;
}

export interface EvolDataInterface {
  year: number;
}

export interface EvolFluxDataInterface extends EvolDataInterface {
  journeys: number;
  has_incentive: number;
  passengers: number;
  distance: number;
}
export interface EvolDistanceDataInterface extends EvolDataInterface {
  distance: number;
  journeys: number;
}

export interface EvolOccupationDataInterface extends EvolDataInterface {
  journeys: number;
  trips: number;
  has_incentive: number;
  occupation_rate: number;
}

export interface DistributionDistanceDataInterface {
  territory: INSEECode;
  l_territory: PerimeterLabel;
  direction: Direction;
  distances: Distance[];
}
export interface HourlyDistributionDataInterface {
  territory: INSEECode;
  l_territory: PerimeterLabel;
  direction: Direction;
  hours: Hour[];
}

export interface BestFluxDataInterface {
  territory_1: INSEECode;
  l_territory_1: PerimeterLabel;
  territory_2: INSEECode;
  l_territory_2: string;
  journeys: number;
}

export interface BestTerritoriesDataInterface {
  code: INSEECode;
  libelle: PerimeterLabel;
  journeys: number;
}
export interface IncentiveDataInterface {
  code: INSEECode;
  libelle: PerimeterLabel;
  direction: Direction;
  // Lignes d'incitation : un trajet à plusieurs financeurs compte plusieurs fois.
  collectivite: number;
  operateur: number;
  autres: number;
  no_incentive: number;
  // Trajets, groupes disjoints dont la somme avec no_incentive fait carpools.
  carpools: number;
  carpools_collectivite_only: number;
  carpools_collectivite_operator: number;
  carpools_operator_only: number;
  carpools_other: number;
}

// Route /observatory/campaigns (vue zone_exposed.campaigns).
export interface CampaignDataInterface {
  type: PerimeterType;
  code: INSEECode;
  // libellé du périmètre ; null si le territoire n'est pas au dernier millésime
  libelle: string | null;
  premiere_campagne: string | null;
  budget_incitations: string | null;
  date_debut: string | null;
  date_fin: string | null;
  conducteur_montant_max_par_passager: string | null;
  conducteur_montant_max_par_mois: number | null;
  conducteur_montant_min_par_passager: string | null;
  conducteur_trajets_max_par_mois: number | null;
  passager_trajets_max_par_mois: number | null;
  passager_gratuite: string | null;
  passager_eligible_gratuite: string | null;
  passager_reduction_ticket: string | null;
  passager_eligibilite_reduction: string | null;
  passager_montant_ticket: string | null;
  zone_sens_des_trajets: string | null;
  zone_exclusion: string | null;
  si_zone_exclue_liste: string | null;
  autre_exclusion: string | null;
  trajet_longueur_min: number | null;
  trajet_longueur_max: number | null;
  trajet_classe_de_preuve: string | null;
  operateurs: string | null;
  autres_informations: string | null;
  lien: string | null;
  geom: Geometry;
}

// Propriétés GeoJSON d'une campagne (noms courts pour la carte et le détail).
export interface CampaignPropertiesInterface {
  name?: string;
  type: PerimeterType;
  code: INSEECode;
  debut: string | null;
  fin: string | null;
  budget: string | null;
  operateurs: string | null;
  p_gratuit: string | null;
  p_eligible: string | null;
  p_t_max: number | null;
  p_tk: string | null;
  p_e_tk: string | null;
  p_m_tk: string | null;
  p_max: number | null;
  c_m_max_p: string | null;
  c_m_max: number | null;
  c_m_min_p: string | null;
  c_t_max: number | null;
  sens: string | null;
  exclusion: string | null;
  liste_exclusion: string | null;
  autre_exclusion: string | null;
  l_min: number | null;
  l_max: number | null;
  classe: string | null;
  lien: string | null;
}

// Fichier statique voies_covoit_*.json (voies réservées au covoiturage).
export interface VoieReserveePropertiesInterface {
  name: string;
  type: string;
  gestionnaire: string;
  localisation: string;
  mise_en_service: string;
  distance: string;
  link: string;
}
