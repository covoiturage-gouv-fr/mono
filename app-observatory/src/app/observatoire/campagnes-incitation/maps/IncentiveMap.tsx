import MaplibreTooltip from "@/components/observatoire/maps/MaplibreTooltip";
import AppMap from "@/components/observatoire/maps/Map";
import { Config } from "@/config";
import { fr } from "@codegouvfr/react-dsfr";
import bbox from "@turf/bbox";
import { FeatureCollection, Geometry } from "geojson";
import { LngLatBoundsLike, MapLayerMouseEvent } from "maplibre-gl";
import { ReactNode, useCallback, useMemo, useState } from "react";
import { LayerProps, Layer, Source } from "react-map-gl/maplibre";

import { getUrl } from "@/helpers/search";
import { DSFR_BLUE_FRANCE } from "@/helpers/palettes";
import type { CampaignPropertiesInterface } from "@/interfaces/observatoire/dataInterfaces";
import { INSEECode, PerimeterType } from "@/interfaces/observatoire/Perimeter";
import { useRouter } from "next/navigation";

export default function IncentiveMap({
  params,
  data,
  loading,
  error,
  sidebar,
}: {
  params: { code: INSEECode; type: PerimeterType; year: string | null };
  data: FeatureCollection<Geometry, CampaignPropertiesInterface>;
  loading: boolean;
  error: string | null;
  sidebar?: ReactNode;
}) {
  const router = useRouter();
  const countryLayer: LayerProps = {
    id: "country",
    source: "campaigns",
    type: "fill",
    paint: {
      "fill-color": DSFR_BLUE_FRANCE,
      "fill-opacity": 0.6,
    },
    filter: ["all", ["==", "type", "country"]],
  };
  const regLayer: LayerProps = {
    id: "reg",
    source: "campaigns",
    type: "fill",
    paint: {
      "fill-color": DSFR_BLUE_FRANCE,
      "fill-opacity": 0.6,
    },
    filter: ["all", ["==", "type", "reg"]],
  };
  const depLayer: LayerProps = {
    id: "dep",
    source: "campaigns",
    type: "fill",
    paint: {
      "fill-color": DSFR_BLUE_FRANCE,
      "fill-opacity": 0.6,
    },
    filter: ["all", ["==", "type", "dep"]],
  };
  const aomLayer: LayerProps = {
    id: "aom",
    source: "campaigns",
    type: "fill",
    paint: {
      "fill-color": DSFR_BLUE_FRANCE,
      "fill-opacity": 0.6,
    },
    filter: ["all", ["==", "type", "aom"]],
  };
  const epciLayer: LayerProps = {
    id: "epci",
    source: "campaigns",
    type: "fill",
    paint: {
      "fill-color": DSFR_BLUE_FRANCE,
      "fill-opacity": 0.6,
    },
    filter: ["all", ["==", "type", "epci"]],
  };

  const mapStyle = Config.get<string>("observatoire.mapStyle");

  const bounds = useMemo(() => {
    const bounds =
      params.code === "XXXXX" ? [-5.225, 41.333, 9.55, 51.2] : bbox(data);
    return bounds as LngLatBoundsLike;
  }, [params.code, data]);

  const [hoverInfo, setHoverInfo] = useState<
    | {
        longitude: number;
        latitude: number;
        properties: CampaignPropertiesInterface;
      }
    | undefined
  >();
  const [cursor, setCursor] = useState<string>("");
  const onMouseEnter = useCallback((e: MapLayerMouseEvent) => {
    setCursor("pointer");
    setHoverInfo({
      longitude: e.lngLat.lng,
      latitude: e.lngLat.lat,
      properties: e.features![0].properties as CampaignPropertiesInterface,
    });
  }, []);
  const onMouseLeave = useCallback(() => {
    setCursor("");
    setHoverInfo(undefined);
  }, []);
  const onMouseMove = useCallback((e: MapLayerMouseEvent) => {
    if (e.features && e.features.length > 0) {
      setHoverInfo({
        longitude: e.lngLat.lng,
        latitude: e.lngLat.lat,
        properties: e.features[0].properties as CampaignPropertiesInterface,
      });
    }
  }, []);
  const onClick = useCallback((e: MapLayerMouseEvent) => {
    if (e.features && e.features.length > 0) {
      const properties = e.features[0].properties as CampaignPropertiesInterface;
      router.push(
        getUrl("campagnes-incitation", {
          territory: properties.code,
          l_territory: properties.name ?? "",
          type: properties.type,
        })
      );
    }
  }, [router]);

  return (
    <>
      {loading && (
        <div className={fr.cx("fr-callout")}>
          <div>Chargement en cours...</div>
        </div>
      )}
      {error && (
        <div className={fr.cx("fr-callout")}>
          <div>{`Un problème est survenu au chargement des données: ${error}`}</div>
        </div>
      )}
      {!loading && !error && data.features.length === 0 && (
        <div className={fr.cx("fr-callout")}>
          <div>{`Ce territoire n'a pas encore réalisé de campagne d'incitation au covoiturage quotidien`}</div>
        </div>
      )}
      {!loading && !error && data.features.length > 0 && (
        <AppMap
          mapStyle={mapStyle}
          bounds={bounds}
          scrollZoom={false}
          interactiveLayerIds={["country", "reg", "dep", "aom", "epci"]}
          cursor={cursor}
          onMouseEnter={onMouseEnter}
          onMouseLeave={onMouseLeave}
          onMouseMove={onMouseMove}
          onClick={onClick}
          sidebar={sidebar}
          sidebarPosition="right"
          sidebarWidth={4}
          download={{ data: data, filename: "occupation", type: "geojson" }}
        >
          <Source id="campaigns" type="geojson" data={data}>
            <Layer {...countryLayer} />
            <Layer {...regLayer} />
            <Layer {...depLayer} />
            <Layer {...aomLayer} />
            <Layer {...epciLayer} />
            {hoverInfo && (
              <MaplibreTooltip
                longitude={hoverInfo.longitude}
                latitude={hoverInfo.latitude}
                title={hoverInfo.properties.name ?? "Campagne"}
                rows={[
                  [
                    "Campagne active",
                    hoverInfo.properties.debut && hoverInfo.properties.fin
                      ? `du ${new Date(hoverInfo.properties.debut).toLocaleDateString("fr-FR")} au ${new Date(hoverInfo.properties.fin).toLocaleDateString("fr-FR")}`
                      : undefined,
                  ],
                  ["Budget", hoverInfo.properties.budget ? `${Number(hoverInfo.properties.budget).toLocaleString("fr-FR")} €` : undefined],
                ]}
              />
            )}
          </Source>
        </AppMap>
      )}
    </>
  );
}
