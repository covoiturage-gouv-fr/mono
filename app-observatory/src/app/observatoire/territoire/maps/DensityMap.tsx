import type { TerritoryMapProps } from '@/interfaces/observatoire/componentsInterfaces';
import { deckTooltip } from '@/components/observatoire/maps/MapTooltip';
import Frame from '@/components/observatoire/Frame';
import DeckMap from '@/components/observatoire/maps/DeckMap';
import { Config } from '@/config';
import { OBSERVATORY_API_URL } from '@/helpers/api';
import { classColor, getLegendClasses, jenks } from '@/helpers/analysis';
import { MAP_SEQUENTIAL } from '@/helpers/palettes';
import { hexagonsExtent } from '@/helpers/map';
import { densityTable } from '@/helpers/mapTables';
import { useApi } from '@/hooks/useApi';
import type { DensityDataInterface } from '@/interfaces/observatoire/dataInterfaces';
import type { PickingInfo } from '@deck.gl/core';
import { H3HexagonLayer } from '@deck.gl/geo-layers';
import { LngLatBoundsLike } from 'maplibre-gl';
import { useCallback, useMemo } from 'react';
import { useDashboardContext } from '../../../../context/DashboardProvider';

// Même opacité que les cercles du taux d'occupation : classes contrastées, noms de lieux encore lisibles.
const OPACITY = 0.8;

export default function DensityMap({ title, contour }: TerritoryMapProps) {
  const { dashboard } = useDashboardContext();
  const mapTitle = title;
  const url = () => {
    const params = [
      `code=${dashboard.params.code}`,
      `type=${dashboard.params.type}`,
      `year=${dashboard.params.year}`,
      `n=8`,
    ];
    switch (dashboard.params.period) {
      case "month":
        params.push(`month=${dashboard.params.month}`);
        break;
      case "trimester":
        params.push(`trimester=${dashboard.params.trimester}`);
        break;
      case "semester":
        params.push(`semester=${dashboard.params.semester}`);
        break;
    }
    return `${OBSERVATORY_API_URL}/location?${params.join("&")}`;
  };
  const { data, error, loading } = useApi<DensityDataInterface[]>(url());
  const mapStyle = Config.get<string>('observatoire.mapStyle');

  const analysis = useMemo(() => {
    return data ? jenks(
      data,
        'count',
        MAP_SEQUENTIAL,
        [10, 10, 10, 10, 10],
      )
    : [];
  }, [data]);

  const table = useCallback(() => densityTable(data ?? [], analysis), [data, analysis]);

  const layer = new H3HexagonLayer<DensityDataInterface>({
    id: 'densite-layer',
    data: data ?? [],
    opacity: OPACITY,
    pickable: true,
    extruded: false,
    // Contour en mètres : invisible quand les mailles ne font que quelques pixels, net au zoom.
    stroked: true,
    lineWidthUnits: 'meters',
    getLineWidth: 25,
    getLineColor: [0, 0, 95, 140],
    getHexagon: (d) => d.hex,
    getFillColor: (d) => classColor(d.count, analysis),
  });
  const bounds = useMemo<LngLatBoundsLike | undefined>(
    () => (dashboard.params.code === 'XXXXX' ? [-5.225, 41.333, 9.55, 51.2] : hexagonsExtent(data ?? [])),
    [dashboard.params.code, data],
  );
  const tooltip = ({ object }: PickingInfo<DensityDataInterface>) =>
    object
      ? deckTooltip({
          title: 'Maille hexagonale',
          rows: [['Départs et arrivées', object.count]],
        })
      : null;

  return (
    <>
      {(loading || error !== null || !data?.length) && (
        <Frame title={title} state={loading ? "loading" : error !== null ? "error" : "empty"} />
      )}
      {!loading && !error && data && data.length > 0 && (
        <DeckMap 
          contour={contour}
          title={mapTitle} 
          tooltip={tooltip} 
          mapStyle={mapStyle} 
          layers={[layer]} 
          bounds={bounds} 
          legend={[
            {
              title: 'Départs et arrivées par maille',
              subtitle: "Maille hexagonale d'environ 0,7 km²",
              type: 'interval',
              classes: getLegendClasses(analysis, 'interval'),
              note: 'Chaque trajet compte dans la maille de son départ et dans celle de son arrivée. Classes calculées sur la période affichée.',
              opacity: OPACITY,
            },
          ]}
          scrollZoom={false}
          table={table}
          download={{ data: data, filename: "densite" }}
        />
      )}
    </>
  );
}
