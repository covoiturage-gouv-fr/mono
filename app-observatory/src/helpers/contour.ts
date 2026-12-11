import { OBSERVATORY_API_URL } from "@/helpers/api";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";
import bbox from "@turf/bbox";
import type { Geometry } from "geojson";
import type { LngLatBoundsLike } from "maplibre-gl";

/** Trait noir sur halo blanc : se détache des limites et autoroutes grises du fond IGN
 * comme des données (bleues, orange) qu'il entoure. */
export const CONTOUR_COLOR = "#161616";
export const CONTOUR_WIDTH = 3;
export const CONTOUR_HALO_COLOR = "#ffffff";
export const CONTOUR_HALO_WIDTH = 7;
/** Pointillé, en multiples de l'épaisseur du trait (même unité pour MapLibre et deck.gl) :
 * le contour se distingue des limites administratives continues du fond. */
export const CONTOUR_DASH: [number, number] = [2, 1.5];

export const contourUrl = (code: string, type: PerimeterType): string | null =>
  type === "country" ? null : `${OBSERVATORY_API_URL}/territory/contour?${new URLSearchParams({ code, type })}`;

/** Cadrage des cartes : l'emprise du contour du territoire, quelles que soient les données
 * affichées ; celle des données en repli (France, contour pas encore chargé). */
export const contourBounds = (
  contour: Geometry | null | undefined,
  fallback: LngLatBoundsLike | undefined,
): LngLatBoundsLike | undefined => (contour ? (bbox(contour) as [number, number, number, number]) : fallback);
