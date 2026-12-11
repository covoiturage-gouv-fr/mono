import type { TerritoryMapProps } from "@/interfaces/observatoire/componentsInterfaces";
import MaplibreTooltip from "@/components/observatoire/maps/MaplibreTooltip";
import { occupationTable } from '@/helpers/mapTables';
import Frame from '@/components/observatoire/Frame';
import AppMap from "@/components/observatoire/maps/Map";
import { Config } from "@/config";
import { getLegendClasses, hexToRgb } from "@/helpers/analysis";
import { LEGEND_NEUTRAL, MAP_SEQUENTIAL } from "@/helpers/palettes";
import { GetApiUrl } from "@/helpers/api";
import { useApi } from "@/hooks/useApi";
import { ClasseInterface } from "@/interfaces/observatoire/componentsInterfaces";
import type { OccupationDataInterface } from "@/interfaces/observatoire/dataInterfaces";
import { AnalysisInterface } from "@/interfaces/observatoire/helpersInterfaces";
import bbox from "@turf/bbox";
import { feature, featureCollection } from "@turf/helpers";
import { LngLatBoundsLike, MapLayerMouseEvent } from "maplibre-gl";
import { useCallback, useMemo, useState } from "react";
import { LayerProps, Layer, Source } from "react-map-gl/maplibre";
import { useDashboardContext } from "../../../../context/DashboardProvider";

const OCCUPATION_STOPS = [2, 2.25, 2.5, 2.75, 3];
const OCCUPATION_COLORS = MAP_SEQUENTIAL;

export default function OccupationMap({ title, contour, observe }: TerritoryMapProps) {
  const { dashboard } = useDashboardContext();
  const mapTitle = title;
  const params = [
    `code=${dashboard.params.code}`,
    `type=${dashboard.params.type}`,
    `observe=${observe ?? dashboard.params.observe}`,
    `year=${dashboard.params.year}`,
    `direction=both`,
  ];
  const url = GetApiUrl("occupation", params);
  const { data, error, loading } = useApi<OccupationDataInterface[]>(url);
  const table = useCallback(() => occupationTable(data ?? []), [data]);
  const geojson = useMemo(() => {
    const occupationData = data ?? [];
    return featureCollection(
      occupationData.map((d) =>
        feature(d.geom, {
          territory: d.code,
          l_territory: d.libelle,
          journeys: d.journeys,
          occupation_rate: Number(d.occupation_rate),
        }),
      ),
    );
  }, [data]);

  const layer: LayerProps = {
    id: "occupation",
    source: "occupation",
    type: "circle",
    paint: {
      "circle-radius": {
        property: "journeys",
        type: "exponential",
        stops: [
          [0, 0],
          [10, 5],
          [100, 10],
          [10000, 20],
          [100000, 40],
        ],
      },
      "circle-color": {
        property: "occupation_rate",
        type: "interval",
        stops: OCCUPATION_STOPS.map((stop, i): [number, string] => [stop, OCCUPATION_COLORS[i]]),
      },
      "circle-stroke-color": "black",
      "circle-stroke-width": 1,
      "circle-opacity": 0.8,
    },
  };

  const mapStyle = Config.get<string>("observatoire.mapStyle");

  const analysis: AnalysisInterface[] = OCCUPATION_STOPS.map((val, i) => ({
    color: hexToRgb(OCCUPATION_COLORS[i]),
    val,
    width: 10,
  }));

  const classes: ClasseInterface[] = [
    { color: hexToRgb(LEGEND_NEUTRAL), val: ">= 100 000", width: 40 },
    { color: hexToRgb(LEGEND_NEUTRAL), val: "10 000", width: 20 },
    { color: hexToRgb(LEGEND_NEUTRAL), val: "100", width: 10 },
    { color: hexToRgb(LEGEND_NEUTRAL), val: "10", width: 5 },
  ];

  const bounds = useMemo(() => {
    const bounds =
      dashboard.params.code === "XXXXX"
        ? [-5.225, 41.333, 9.55, 51.2]
        : bbox(geojson);
    return bounds as LngLatBoundsLike;
  }, [dashboard.params.code, geojson]);

  const [hoverInfo, setHoverInfo] = useState<
    | {
        longitude: number;
        latitude: number;
        properties: OccupationDataInterface;
      }
    | undefined
  >();
  const [cursor, setCursor] = useState<string>("");
  const onMouseEnter = useCallback((e: MapLayerMouseEvent) => {
    setCursor("pointer");
    setHoverInfo({
      longitude: e.lngLat.lng,
      latitude: e.lngLat.lat,
      properties: e.features![0].properties as OccupationDataInterface,
    });
  }, []);
  const onMouseLeave = useCallback(() => {
    setCursor("");
    setHoverInfo(undefined);
  }, []);

  return (
    <>
      {(loading || error !== null || !data?.length) && (
        <Frame title={title} state={loading ? "loading" : error !== null ? "error" : "empty"} />
      )}
      {!loading && !error && data && data.length > 0 && (
        <AppMap
          contour={contour}
          title={mapTitle}
          mapStyle={mapStyle}
          bounds={bounds}
          scrollZoom={false}
          legend={[
            {
              title: "Nombre de véhicules partagés",
              type: "proportional_circles",
              classes: classes,
              order: 2,
            },
            {
              title: "Taux d'occupation",
              type: "interval",
              classes: getLegendClasses(analysis, "interval"),
              order: 1,
            },
          ]}
          interactiveLayerIds={["occupation"]}
          cursor={cursor}
          onMouseEnter={onMouseEnter}
          onMouseLeave={onMouseLeave}
          download={{ data: geojson, filename: "occupation", type: "geojson" }}
          table={table}
        >
          <Source id="occupation" type="geojson" data={geojson}>
            <Layer {...layer} />
            {hoverInfo && (
              <MaplibreTooltip
                longitude={hoverInfo.longitude}
                latitude={hoverInfo.latitude}
                title={(hoverInfo.properties as unknown as { l_territory: string }).l_territory}
                rows={[
                  ["Taux d’occupation", Number(hoverInfo.properties.occupation_rate).toLocaleString("fr-FR", { maximumFractionDigits: 2 })],
                  ["Véhicules partagés", hoverInfo.properties.journeys],
                ]}
              />
            )}
          </Source>
        </AppMap>
      )}
    </>
  );
}
