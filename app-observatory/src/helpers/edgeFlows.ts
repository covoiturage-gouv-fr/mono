import { OBSERVATORY_API_URL } from "@/helpers/api";
import { hexToRgb } from "@/helpers/analysis";
import { MAP_SEQUENTIAL } from "@/helpers/palettes";
import type { PeriodType } from "@/interfaces/observatoire/componentsInterfaces";

/** Classes affichées : flow_class de zone_exposed.edge_flows_map (1 à 6, bornes 10, 30, 100, 300, 1 000, 3 000)
 * avec 1 et 2 regroupées, car aucune couleur DSFR assez claire ne passe 3:1 pour les distinguer. */
export const EDGE_CLASSES = [
  { min: 10, label: "10 à 99", width: 1.5 },
  { min: 100, label: "100 à 299", width: 2.5 },
  { min: 300, label: "300 à 999", width: 3.5 },
  { min: 1000, label: "1 000 à 2 999", width: 4.5 },
  { min: 3000, label: "3 000 et plus", width: 6 },
].map((c, i) => ({ ...c, color: hexToRgb(MAP_SEQUENTIAL[i]) }));

/** Liseré sombre sous chaque tronçon : la classe la plus claire reste visible sur le fond, et les voies parallèles se séparent. */
export const EDGE_HALO = 2;
export const EDGE_HALO_COLOR: [number, number, number, number] = [58, 58, 58, 255];

export const edgeClass = (flowClass: number | undefined) =>
  EDGE_CLASSES[Math.max((flowClass ?? 1) - 2, 0)] ?? EDGE_CLASSES[0];

/** Tuiles calculées au mois et à l'année seulement ; null pour un trimestre ou un semestre. */
export const edgeTilesUrl = (period: PeriodType, year: number, month?: number): string | null => {
  if (period !== "month" && period !== "year") return null;
  const params = new URLSearchParams({ year: String(year) });
  if (period === "month" && month) params.set("month", String(month));
  return `${OBSERVATORY_API_URL}/edge-flows/{z}/{x}/{y}.mvt?${params}`;
};
