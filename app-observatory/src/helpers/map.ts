import bbox from '@turf/bbox';
import { cellToLatLng } from 'h3-js';
import { FeatureCollection } from 'geojson';
import type { LngLatBoundsLike, MapGeoJSONFeature } from 'maplibre-gl';
import { MapRef } from 'react-map-gl/maplibre';
import type { ViewInterface } from '@/interfaces/observatoire/componentsInterfaces';

export function getBbox(data: MapGeoJSONFeature) {
  const bounds = bbox(data);
  const coords: LngLatBoundsLike = [bounds[0], bounds[1], bounds[2], bounds[3]];
  return coords;
}

const PADDING = 20;

// bbox de turf sur une liste vide : [Infinity, Infinity, -Infinity, -Infinity].
const isValid = (bounds?: LngLatBoundsLike): bounds is LngLatBoundsLike =>
  Array.isArray(bounds) && bounds.flat().every((v) => Number.isFinite(v));

export const FRANCE_VIEW: ViewInterface = { latitude: 46.9, longitude: 1.7, zoom: 5 };

/** Vue de départ : la bounding box est appliquée à la création de la carte, sans attendre son `load`. */
export const initialViewFor = (bounds?: LngLatBoundsLike, view?: ViewInterface) =>
  view ?? (isValid(bounds) ? { bounds, fitBoundsOptions: { padding: PADDING } } : FRANCE_VIEW);

export const fitBounds = (map: MapRef | null, bounds?: LngLatBoundsLike) => {
  if (map && isValid(bounds)) {
    map.fitBounds(bounds, { padding: PADDING });
  }
};

export const parseJSONFile = async <T = unknown>(path:string) => {
  const response = await fetch(path);
  const text = await response.text();
  const parseData = JSON.parse(text) as T;
  return parseData;
}

export const downloadData = <T extends object>(filename:string, data:T[] | FeatureCollection, type?:'csv' | 'geojson') => {
  let blob = new Blob([JSON.stringify(data)],{type:'application/json'});
  if (type === 'csv' && Array.isArray(data)){
    const header = Object.keys(data[0]) as (keyof T)[];
    const replacer = (value:unknown) => value === null ? '' : value;
    const csv = [
      header.join(','), // header row first
      ...data.map((row) => header.map((fieldName) => JSON.stringify(replacer(row[fieldName]))).join(','))
    ].join('\r\n');
    blob = new Blob([csv],{type:'text/csv'});
  } 
  const fileURL = window.URL.createObjectURL(blob);
  const fileLink = document.createElement('a');
  fileLink.href = fileURL;
  fileLink.title = `Télécharger le ficher ${filename}.${type ?? 'json'}`;
  fileLink.setAttribute('download', `${filename}.${type ?? 'json'}`);
  document.body.appendChild(fileLink);
  fileLink.click();
}

// Part des départs et arrivées gardée pour cadrer la carte de densité.
const EXTENT_SHARE = 0.95;
// Marge autour des centres des hexagones extrêmes (~1 km), pour ne pas couper leurs bords.
const MARGIN_DEGREES = 0.01;

const weightedQuantile = (indicatorValuesById: [number, number][], q: number) => {
  const total = indicatorValuesById.reduce((s, [, weight]) => s + weight, 0);
  let cumulative = 0;
  for (const [v, weight] of indicatorValuesById) {
    cumulative += weight;
    if (cumulative >= q * total) return v;
  }
  return indicatorValuesById[indicatorValuesById.length - 1][0];
};

/**
 * Emprise des hexagones de densité, pondérée par leur nombre de départs et arrivées.
 * Les trajets comptent aussi à leur autre bout, parfois très loin du territoire :
 * on garde le cœur (PART_EMPRISE) plutôt que la bbox de tous les hexagones.
 */
export const hexagonsExtent = (data: { hex: string; count: number }[]): LngLatBoundsLike | undefined => {
  if (!data.length) return undefined;
  const centers = data.map((d) => ({ latLng: cellToLatLng(d.hex), poids: Math.max(d.count, 0) || 1 }));
  const axe = (i: 0 | 1) =>
    centers.map((c) => [c.latLng[i], c.poids] as [number, number]).sort((a, b) => a[0] - b[0]);
  const lat = axe(0);
  const lng = axe(1);
  const queue = (1 - EXTENT_SHARE) / 2;
  return [
    weightedQuantile(lng, queue) - MARGIN_DEGREES,
    weightedQuantile(lat, queue) - MARGIN_DEGREES,
    weightedQuantile(lng, 1 - queue) + MARGIN_DEGREES,
    weightedQuantile(lat, 1 - queue) + MARGIN_DEGREES,
  ];
};

/** Libellés MapLibre en français ; le nom de la carte distingue les régions de la page (RGAA 8.7, 11.9). */
export const mapLocale = (title?: string): Record<string, string> => ({
  'Map.Title': title ? `Carte : ${title}` : 'Carte',
  'NavigationControl.ZoomIn': 'Zoomer',
  'NavigationControl.ZoomOut': 'Dézoomer',
  'NavigationControl.ResetBearing': 'Faire pivoter la carte (glisser), réorienter vers le nord (cliquer)',
  'FullscreenControl.Enter': 'Afficher la carte en plein écran',
  'FullscreenControl.Exit': 'Quitter le plein écran',
  'AttributionControl.ToggleAttribution': 'Afficher ou masquer les sources de la carte',
  'AttributionControl.MapFeedback': 'Signaler une erreur sur la carte',
  'LogoControl.Title': 'Logo MapLibre',
});
