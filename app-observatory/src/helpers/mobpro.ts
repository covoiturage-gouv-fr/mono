import type { PeriodType } from "@/interfaces/observatoire/componentsInterfaces";

/** L'INSEE déconseille d'interpréter un effectif pondéré du recensement sous ce seuil. */
export const MOBPRO_MIN_WORKERS = 200;

const MONTHS: Record<PeriodType, number> = { month: 1, trimester: 3, semester: 6, year: 12 };

/** Seules des périodes complètes sont proposées : un trimestre compte toujours 3 mois. */
export const monthsOfPeriod = (period: PeriodType) => MONTHS[period];

/** Un aller-retour par jour ouvré : trajets d'un navetteur qui covoiture tous les jours pour aller travailler. */
export const TRIPS_PER_COMMUTER_MONTH = 40;

/** Trajets passagers et trajets conducteurs : l'INSEE range conducteurs et passagers parmi les actifs en voiture. */
export const carpoolerTrips = (passengers: unknown, driverTrips: unknown): number | undefined =>
  passengers == null || driverTrips == null ? undefined : Number(passengers) + Number(driverTrips);

/**
 * Trajets covoiturés convertis en navetteurs (moyenne mensuelle ÷ 40) pour 1 000 actifs allant travailler en
 * voiture : le recensement compte des personnes, le registre des trajets. Un ordre de grandeur, pas une part de marché.
 */
export const commutersPer1000CarWorkers = (
  trips: number | undefined,
  carWorkers: number | null | undefined,
  months: number,
): number | undefined =>
  trips === undefined || !carWorkers || carWorkers < MOBPRO_MIN_WORKERS
    ? undefined
    : Math.round((trips / months / TRIPS_PER_COMMUTER_MONTH / carWorkers) * 10_000) / 10;
