// Cartes : palettes lisibles par les daltoniens, la charte DSFR n'ayant pas de teintes
// intermédiaires pour 5 classes. Graphiques simples et courbes : couleurs DSFR.

export const DSFR_BLUE_FRANCE = "#000091";

/** Bleu France seul, de blue-france-850 à la borne foncée de dsfr-chart, interpolé en OKLab :
 * seule la clarté varie, à pas réguliers, donc lisible quelle que soit la vision des couleurs. */
export const MAP_SEQUENTIAL = ["#cacafb", "#8e99d4", "#5669ad", "#223a86", "#00005f"];

/** Paul Tol « muted » : tons sourds, distincts pour les daltoniens. */
export const MAP_CATEGORICAL = ["#332288", "#cc6677", "#44aa99", "#ddcc77", "#88ccee", "#117733", "#999933"];

export const MAP_OTHER = "#dddddd";

/** Fond des symboles de légende qui ne portent qu'une taille. */
export const LEGEND_NEUTRAL = "#e5e5e5";
