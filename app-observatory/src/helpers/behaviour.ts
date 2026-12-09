import { OBSERVATORY_API_URL } from "@/helpers/api";
import {
  BehaviourDataInterface,
  BehaviourEvolDataInterface,
  BehaviourRole,
  CohortDataInterface,
} from "@/interfaces/observatoire/dataInterfaces";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";
import { monthLabel } from "./territoryUrl";

const yearAndMonth = (yearMonth: string) => {
  const [year, month] = yearMonth.split("-").map(Number);
  return { year, month };
};

const toMonth = (ym: number) => {
  const year = Math.floor((ym - 1) / 12);
  return `${year}-${String(ym - year * 12).padStart(2, "0")}`;
};

const ymIndex = (year: number, month: number) => year * 12 + month;

export const behaviourUrl = (code: string, type: PerimeterType, yearMonth: string | undefined) => {
  if (!yearMonth) return null;
  const { year, month } = yearAndMonth(yearMonth);
  const params = new URLSearchParams({ code, type, year: String(year), month: String(month) });
  return `${OBSERVATORY_API_URL}/behaviour?${params}`;
};

export const evolBehaviourUrl = (code: string, type: PerimeterType, role: BehaviourRole, yearMonth: string, past = 2) => {
  const { year, month } = yearAndMonth(yearMonth);
  const params = new URLSearchParams({ code, type, role, past: String(past), year: String(year), month: String(month) });
  return `${OBSERVATORY_API_URL}/evol-behaviour?${params}`;
};

export const cohortsUrl = (code: string, type: PerimeterType, role: BehaviourRole, yearMonth: string) => {
  const { year, month } = yearAndMonth(yearMonth);
  const params = new URLSearchParams({ code, type, role, year: String(year), month: String(month) });
  return `${OBSERVATORY_API_URL}/cohorts?${params}`;
};

/** Les cohortes n'existent qu'à partir de l'EPCI. */
export const hasCohorts = (type: PerimeterType) => type !== "com";

export const roleRow = (rows: BehaviourDataInterface[] | undefined, role: BehaviourRole) =>
  rows?.find((r) => r.role === role);

/** Points calculés par le datalake : mois écoulés depuis l'arrivée de la cohorte. */
const COHORT_POINTS = [1, 3, 6, 12];

/** Axe des cohortes en mois réels : sans les mois intermédiaires, 1→3 aurait la largeur de 6→12. */
export const COHORT_MONTHS = Array.from({ length: 12 }, (_, i) => i + 1);

export const cohortMonthLabel = (k: number) => `${k} mois`;

export const formatPercent = (v: number) =>
  Number.isNaN(v) ? "—" : `${v.toLocaleString("fr-FR", { maximumFractionDigits: 1 })} %`;

/** Cohortes tracées : arrivées 12, 9, 6 et 3 mois avant le mois affiché. */
const COHORT_OFFSETS = [12, 9, 6, 3];

const percentOf = (v: number | string | null) => (v == null ? NaN : Math.round(Number(v) * 1000) / 10);

export interface CohortCurve {
  label: string;
  size: number;
  /** Rétention en %, alignée sur COHORT_MONTHS ; NaN = point non calculé ou pas encore observé. */
  data: number[];
}

export const cohortCurves = (rows: CohortDataInterface[], yearMonth: string): CohortCurve[] => {
  const { year, month } = yearAndMonth(yearMonth);
  const shown = ymIndex(year, month);
  return COHORT_OFFSETS.flatMap((offset) => {
    const cohort = shown - offset;
    const points = rows.filter((r) => ymIndex(r.cohort_year, r.cohort_month) === cohort);
    if (points.length === 0) return [];
    return [
      {
        label: `Arrivés en ${monthLabel(toMonth(cohort)).toLowerCase()}`,
        size: Number(points[0].cohort_size),
        data: COHORT_MONTHS.map((k) =>
          COHORT_POINTS.includes(k) ? percentOf(points.find((p) => p.k === k)?.retention ?? null) : NaN,
        ),
      },
    ];
  });
};

export const SENIORITY_LABELS = [
  "Moins de 3 mois",
  "3 à 6 mois",
  "6 à 12 mois",
  "1 à 2 ans",
  "Plus de 2 ans",
];

/** Vide si masqué par le secret statistique (commune sous 10 actifs). */
/** Parts en % des actifs par tranche ; vide si masqué par le secret statistique. */
export const seniorityShares = (b: BehaviourDataInterface): number[] => {
  const values = [b.seniority_lt_3m, b.seniority_3_6m, b.seniority_6_12m, b.seniority_12_24m, b.seniority_24m_plus];
  if (values.some((v) => v == null)) return [];
  const counts = values.map(Number);
  const total = counts.reduce((a, c) => a + c, 0);
  return total ? counts.map((c) => Math.round((c / total) * 1000) / 10) : [];
};

export interface BehaviourEvolution {
  labels: string[];
  retention: number[];
  regularShare: number[];
  active: number[];
}

/** Série du plus ancien au plus récent, arrêtée au mois affiché. */
export const behaviourEvolution = (rows: BehaviourEvolDataInterface[], yearMonth: string): BehaviourEvolution => {
  const { year, month } = yearAndMonth(yearMonth);
  const kept = rows
    .filter((r) => ymIndex(Number(r.year), Number(r.month)) <= ymIndex(year, month))
    .sort((a, b) => ymIndex(a.year, a.month) - ymIndex(b.year, b.month));
  return {
    labels: kept.map((r) => monthLabel(toMonth(ymIndex(Number(r.year), Number(r.month))))),
    retention: kept.map((r) => percentOf(r.retention_3m)),
    active: kept.map((r) => Number(r.active_users)),
    regularShare: kept.map((r) =>
      r.regular_users != null && Number(r.active_users)
        ? Math.round((Number(r.regular_users) / Number(r.active_users)) * 1000) / 10
        : NaN,
    ),
  };
};
