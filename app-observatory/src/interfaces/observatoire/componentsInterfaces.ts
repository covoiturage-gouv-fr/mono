import type { Geometry } from "geojson";
import type { FrameState, DataTableSource, Download } from "@/components/observatoire/Frame";
import { FrCxArg } from "@codegouvfr/react-dsfr";
import type { LayersList, PickingInfo } from "@deck.gl/core";
import { LngLatBoundsLike, MapLayerMouseEvent } from "maplibre-gl";
import { ReactNode } from "react";
import type { Row } from "@/interfaces/cms/strapi";
import { INSEECode, PerimeterType } from "./Perimeter";

export interface ViewInterface {
  latitude: number;
  longitude: number;
  zoom: number;
}

export interface LegendInterface {
  title: string;
  type: string;
  classes: ClasseInterface[];
  order?: number;
  subtitle?: string;
  note?: string;
  // opacité de la couche, reportée sur les pastilles pour qu'elles ressemblent à la carte
  opacity?: number;
}

export interface ClasseInterface {
  color: number[];
  val: string;
  width: number;
}

export interface MapInterface {
  title?: string;
  /** Contour du territoire étudié, tracé au-dessus des données. */
  contour?: Geometry | null;
  height?: string | number;
  width?: string | number;
  initialView?: ViewInterface;
  mapStyle?: string;
  scrollZoom?: boolean;
  bounds?: LngLatBoundsLike;
  download?: Download;
  /** Équivalent texte de la carte (RGAA 1.x). */
  table?: DataTableSource;
  state?: FrameState;
  /** Boutons propres au bloc, dans la barre d'actions du cadre. */
  actions?: ReactNode;
  children?: ReactNode;
  legend?: LegendInterface[];
  sidebar?: ReactNode;
  sidebarPosition?: "left" | "right";
  sidebarWidth?: number;
  cursor?: string;
  onMouseEnter?: (e: MapLayerMouseEvent) => void;
  onMouseLeave?: (e: MapLayerMouseEvent) => void;
  onMouseMove?: (e: MapLayerMouseEvent) => void;
  onClick?: (e: MapLayerMouseEvent) => void;
  interactiveLayerIds?: string[];
}

/** Carte des vues Flux et Territoires : le contour est chargé une fois pour toutes les cartes de la vue. */
export interface TerritoryMapProps {
  title: string;
  contour?: Geometry | null;
  /** Maille propre au bloc ; sinon celle de DashboardProvider. */
  observe?: string;
}

export interface DeckMapInterface extends MapInterface {
  layers?: LayersList;
  tooltip?: ((info: PickingInfo) => DeckTooltipContent | null) | null;
}

export interface DeckTooltipContent {
  html: string;
  className: string;
  style: object;
}

export interface SearchParamsInterface {
  code: INSEECode;
  type: PerimeterType;
  observe: PerimeterType;
  year: number;
  month?: number;
  trimester?: number;
  semester?: number;
  period: PeriodType;
  map?: number;
  graph?: number;
}

export interface RowsProps {
  data: Row[];
}

export interface IndicatorProps {
  __component?: string;
  value: string;
  unit: string;
  text: string;
  note?: string;
  items?: string[];
  info?: string;
  icon?: FrCxArg;
  link?: string;
  md?: 3 | 4 | 6;
}

export interface AnalysisProps {
  title?: string;
  content: string;
  link?: {
    title: string;
    url: string;
  };
}

export interface SingleMapProps {
  title: string;
  params: SearchParamsInterface;
}

export type SingleGraphProps = SingleMapProps;

export type FluxIndicators =
  | "journeys"
  | "passengers"
  | "has_incentive"
  | "distance";
export type OccupationIndicators =
  | "journeys"
  | "trips"
  | "has_incentive"
  | "occupation_rate";
export type PeriodType = "month" | "trimester" | "semester" | "year";
