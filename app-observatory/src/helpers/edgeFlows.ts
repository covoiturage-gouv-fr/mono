import { OBSERVATORY_API_URL } from "@/helpers/api";
import type { PeriodType } from "@/interfaces/observatoire/componentsInterfaces";

const rgb = (hex: string) => [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16)) as [number, number, number];

/** Classes affichées : flow_class de zone_exposed.edge_flows_map (1 à 6, bornes 10, 30, 100, 300, 1 000, 3 000)
 * avec 1 et 2 regroupées, car aucune couleur DSFR assez claire ne passe 3:1 pour les distinguer.
 * Couleurs illustratives DSFR (palette obligatoire), toutes à 3:1 au moins sur le liseré blanc ;
 * pas de violet plus foncé que glycine sun : les deux classes du haut ne diffèrent que par l'épaisseur. */
export const EDGE_CLASSES = [
  { min: 10, label: "10 à 99", hex: "#ce614a", width: 1.5 }, // pink-tuile-main-556
  { min: 100, label: "100 à 299", hex: "#e1000f", width: 2.5 }, // red-marianne-main-472
  { min: 300, label: "300 à 999", hex: "#a558a0", width: 3.5 }, // purple-glycine-main-494
  { min: 1000, label: "1 000 à 2 999", hex: "#6e445a", width: 4.5 }, // purple-glycine-sun-319
  { min: 3000, label: "3 000 et plus", hex: "#6e445a", width: 6 }, // purple-glycine-sun-319
].map((c) => ({ ...c, color: rgb(c.hex) }));

/** Liseré blanc sous chaque tronçon : le détache des routes grises du fond et sépare les voies parallèles. */
export const EDGE_HALO = 2;

export const edgeClass = (flowClass: number | undefined) =>
  EDGE_CLASSES[Math.max((flowClass ?? 1) - 2, 0)] ?? EDGE_CLASSES[0];

/** Tuiles calculées au mois et à l'année seulement ; null pour un trimestre ou un semestre. */
export const edgeTilesUrl = (period: PeriodType, year: number, month?: number): string | null => {
  if (period !== "month" && period !== "year") return null;
  const params = new URLSearchParams({ year: String(year) });
  if (period === "month" && month) params.set("month", String(month));
  return `${OBSERVATORY_API_URL}/edge-flows/{z}/{x}/{y}.mvt?${params}`;
};
