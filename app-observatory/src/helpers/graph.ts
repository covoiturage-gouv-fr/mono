import { PeriodType } from "../interfaces/observatoire/componentsInterfaces";
import { monthList, semesterList, trimesterList, yearList } from "./lists";
import { monthLabel, referencePeriod } from "./territoryUrl";

const getPeriodName = (
  periodList: { id: number; name: string }[],
  id: number,
): string => {
  const period = periodList.find((l) => l.id == id);
  return period ? period.name : "";
};

export const chartLabels = (
  data: Record<string, number>[],
  period: PeriodType,
): string[] => {
  const labels: string[] = [];
  switch (period) {
    case "month":
      data.map((d) => {
        labels.push(`${getPeriodName(monthList, d.month)} ${d.year}`);
      });
      break;
    case "trimester":
      data.map((d) => {
        labels.push(`${getPeriodName(trimesterList, d.trimester)} ${d.year}`);
      });
      break;
    case "semester":
      data.map((d) => {
        labels.push(`${getPeriodName(semesterList, d.semester)} ${d.year}`);
      });
      break;
    case "year":
      data.map((d) => {
        labels.push(`${getPeriodName(yearList, d.year)}`);
      });
      break;
  }
  return labels.reverse();
};

export interface Marker {
  /** Libellé de l'axe des abscisses où tracer le repère. */
  label: string;
  /** Texte court écrit au-dessus du trait. */
  caption: string;
  legend: string;
  color: string;
  dashed: boolean;
}

const shortMonth = (yearMonth: string) => {
  const [year, month] = yearMonth.split("-").map(Number);
  return new Date(year, month - 1, 1).toLocaleDateString("fr-FR", { month: "short", year: "numeric" });
};

/** Repères de la courbe sur 24 mois (maquette GEN-846) : le mois affiché et le même mois un an avant. */
export const evolutionMarkers = (yearMonth: string): Marker[] => {
  const previous = referencePeriod(yearMonth, "1an");
  return [
    { label: monthLabel(previous), caption: shortMonth(previous), legend: "Même mois l’an dernier", color: "#6a6af4", dashed: true },
    { label: monthLabel(yearMonth), caption: shortMonth(yearMonth), legend: "Mois affiché", color: "#000091", dashed: false },
  ];
};

/** Lignes mensuelles de l'API jusqu'au mois `mois` inclus (YYYY-MM) : écarte le mois en cours, incomplet. */
export const untilMonth = <T extends Record<string, number>>(data: T[], yearMonth: string): T[] => {
  const [year, month] = yearMonth.split("-").map(Number);
  return data.filter((d) => Number(d.year) * 12 + Number(d.month) <= year * 12 + month);
};
