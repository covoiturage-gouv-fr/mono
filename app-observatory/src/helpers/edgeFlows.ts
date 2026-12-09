import { OBSERVATORY_API_URL } from "@/helpers/api";
import type { PeriodType } from "@/interfaces/observatoire/componentsInterfaces";

/** Classes de zone_exposed.edge_flows_map (flow_class 1 à 6) : bornes basses des trajets par tronçon. */
export const EDGE_CLASSES = [
  { min: 10, label: "10 à 29", color: [253, 212, 158], width: 1 },
  { min: 30, label: "30 à 99", color: [253, 187, 132], width: 1.5 },
  { min: 100, label: "100 à 299", color: [252, 141, 89], width: 2 },
  { min: 300, label: "300 à 999", color: [227, 74, 51], width: 3 },
  { min: 1000, label: "1 000 à 2 999", color: [179, 0, 0], width: 4.5 },
  { min: 3000, label: "3 000 et plus", color: [127, 0, 0], width: 6 },
] as const;

export const edgeClass = (flowClass: number | undefined) => EDGE_CLASSES[(flowClass ?? 1) - 1] ?? EDGE_CLASSES[0];

/** Tuiles calculées au mois et à l'année seulement ; null pour un trimestre ou un semestre. */
export const edgeTilesUrl = (period: PeriodType, year: number, month?: number): string | null => {
  if (period !== "month" && period !== "year") return null;
  const params = new URLSearchParams({ year: String(year) });
  if (period === "month" && month) params.set("month", String(month));
  return `${OBSERVATORY_API_URL}/edge-flows/{z}/{x}/{y}.mvt?${params}`;
};
