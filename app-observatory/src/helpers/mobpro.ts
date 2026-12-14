import type { PeriodType } from "@/interfaces/observatoire/componentsInterfaces";

/** L'INSEE déconseille d'interpréter un effectif pondéré du recensement sous ce seuil. */
export const MOBPRO_MIN_WORKERS = 200;

const MONTHS: Record<PeriodType, number> = { month: 1, trimester: 3, semester: 6, year: 12 };

/** Seules des périodes complètes sont proposées : un trimestre compte toujours 3 mois. */
export const monthsOfPeriod = (period: PeriodType) => MONTHS[period];

/** Un aller-retour par jour ouvré : trajets passagers d'un actif qui covoiture tous les jours pour aller travailler. */
export const PASSENGER_TRIPS_PER_COMMUTER_MONTH = 40;

/**
 * Passagers convertis en actifs (moyenne mensuelle ÷ 40) pour 1 000 actifs allant travailler en voiture : le
 * recensement compte des personnes, le registre des trajets. Un ordre de grandeur, pas une part de marché.
 */
export const carpoolersPer1000CarWorkers = (
  passengers: number | undefined,
  carWorkers: number | null | undefined,
  months: number,
): number | undefined =>
  passengers === undefined || !carWorkers || carWorkers < MOBPRO_MIN_WORKERS
    ? undefined
    : Math.round((passengers / months / PASSENGER_TRIPS_PER_COMMUTER_MONTH / carWorkers) * 10_000) / 10;

const quantile = (sorted: number[], q: number) => {
  const pos = (sorted.length - 1) * q;
  const lo = Math.floor(pos);
  return sorted[lo] + (pos - lo) * ((sorted[lo + 1] ?? sorted[lo]) - sorted[lo]);
};

/**
 * Fort potentiel, parmi les liaisons qui ont un indice : plus d'actifs en voiture que la médiane et un
 * indice dans le quart le plus bas. Relatif aux liaisons affichées, donc au territoire.
 */
export const highPotential = (links: { carWorkers?: number | null; index?: number }[]): boolean[] => {
  const eligible = links.filter((l) => l.index !== undefined);
  if (!eligible.length) return links.map(() => false);
  const workers = quantile(eligible.map((l) => Number(l.carWorkers)).sort((a, b) => a - b), 0.5);
  const index = quantile(eligible.map((l) => l.index!).sort((a, b) => a - b), 0.25);
  return links.map((l) => l.index !== undefined && Number(l.carWorkers) > workers && l.index <= index);
};
