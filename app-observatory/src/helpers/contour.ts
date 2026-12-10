import { OBSERVATORY_API_URL } from "@/helpers/api";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";

/** Trait du contour : gris foncé, distinct des données (bleues) qu'il entoure. */
export const CONTOUR_COLOR = "#3a3a3a";
export const CONTOUR_WIDTH = 2;

export const contourUrl = (code: string, type: PerimeterType): string | null =>
  type === "country" ? null : `${OBSERVATORY_API_URL}/territory/contour?${new URLSearchParams({ code, type })}`;
