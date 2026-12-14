import { CompareEntry } from "@/helpers/compare";
import { monthLabel } from "@/helpers/territoryUrl";

export interface MonthlySeries {
  /** « Janvier 2026 », du plus ancien au plus récent. */
  labels: string[];
  values: number[];
}

/** Références tracées avec le territoire : la plus proche puis la France, sans doublon. */
export const curveReferences = (entries: CompareEntry[]): CompareEntry[] => {
  const refs = entries.slice(1);
  const france = refs.find((e) => e.type === "country");
  return [refs[0], france].filter((e, i, all): e is CompareEntry => e !== undefined && all.indexOf(e) === i);
};

const ym = (year: number, month: number) => Number(year) * 12 + Number(month);

/** Lignes mensuelles de l'API (year, month, indicateur) jusqu'au mois `until` inclus, remises dans l'ordre. */
export const monthlySeries = (rows: Record<string, unknown>[], key: string, until: string): MonthlySeries => {
  const [year, month] = until.split("-").map(Number);
  const kept = rows
    .map((r) => ({ at: ym(Number(r.year), Number(r.month)), value: r[key] == null ? NaN : Number(r[key]) }))
    .filter((r) => r.at <= ym(year, month))
    .sort((a, b) => a.at - b.at);
  return {
    labels: kept.map(({ at }) => {
      const y = Math.floor((at - 1) / 12);
      return monthLabel(`${y}-${String(at - y * 12).padStart(2, "0")}`);
    }),
    values: kept.map((r) => r.value),
  };
};

/** Valeurs d'une autre série rangées sur `labels` ; NaN pour un mois absent. */
export const alignOn = (labels: string[], other: MonthlySeries): number[] => {
  const byLabel = new Map(other.labels.map((l, i) => [l, other.values[i]]));
  return labels.map((l) => byLabel.get(l) ?? NaN);
};

const usable = (v: number) => Number.isFinite(v) && v !== 0;

/**
 * Séries en indice 100, toutes basées sur le même mois : le premier où chacune a une valeur non nulle.
 * Avant ce mois, rien n'est tracé.
 */
export const toIndex = (series: number[][]): number[][] => {
  const length = Math.max(0, ...series.map((s) => s.length));
  const base = Array.from({ length }, (_, j) => j).find((j) => series.every((s) => usable(s[j])));
  return series.map((s) =>
    s.map((v, j) => (base === undefined || j < base || !Number.isFinite(v) ? NaN : Math.round((v / s[base]) * 1000) / 10)),
  );
};

/** Parts en % du total, à 0,1 près ; NaN partout si le total est nul. */
export const shares = (values: number[]): number[] => {
  const total = values.reduce((acc, v) => acc + (Number.isFinite(v) ? v : 0), 0);
  return values.map((v) => (total && Number.isFinite(v) ? Math.round((v / total) * 1000) / 10 : NaN));
};
