import { PeriodType } from "../interfaces/observatoire/componentsInterfaces";
import { monthList, semesterList, trimesterList, yearList } from "./lists";
import { moisLabel, periodeReference } from "./territoireUrl";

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

export interface Repere {
  /** Libellé de l'axe des abscisses où tracer le repère. */
  label: string;
  /** Texte court écrit au-dessus du trait. */
  etiquette: string;
  legende: string;
  couleur: string;
  pointille: boolean;
}

const moisCourt = (mois: string) => {
  const [year, month] = mois.split("-").map(Number);
  return new Date(year, month - 1, 1).toLocaleDateString("fr-FR", { month: "short", year: "numeric" });
};

/** Repères de la courbe sur 24 mois (maquette GEN-846) : le mois affiché et le même mois un an avant. */
export const reperesEvolution = (mois: string): Repere[] => {
  const precedent = periodeReference(mois, "1an");
  return [
    { label: moisLabel(precedent), etiquette: moisCourt(precedent), legende: "Même mois l’an dernier", couleur: "#6a6af4", pointille: true },
    { label: moisLabel(mois), etiquette: moisCourt(mois), legende: "Mois affiché", couleur: "#000091", pointille: false },
  ];
};

/** Lignes mensuelles de l'API jusqu'au mois `mois` inclus (YYYY-MM) : écarte le mois en cours, incomplet. */
export const jusquAuMois = <T extends Record<string, number>>(data: T[], mois: string): T[] => {
  const [year, month] = mois.split("-").map(Number);
  return data.filter((d) => Number(d.year) * 12 + Number(d.month) <= year * 12 + month);
};
