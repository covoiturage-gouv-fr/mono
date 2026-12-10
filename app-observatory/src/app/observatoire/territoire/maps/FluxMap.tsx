import type { TerritoryMapProps } from '@/interfaces/observatoire/componentsInterfaces';
import { deckTooltip } from '@/components/observatoire/maps/MapTooltip';
import { flowsTable } from '@/helpers/mapTables';
import Frame from '@/components/observatoire/Frame';
import DeckMap from '@/components/observatoire/maps/DeckMap';
import { Config } from '@/config';
import { classWidth, getLegendClasses, jenks } from '@/helpers/analysis';
import { GetApiUrl } from '@/helpers/api';
import { useApi } from '@/hooks/useApi';
import type { FluxDataInterface } from '@/interfaces/observatoire/dataInterfaces';
import type { PickingInfo } from '@deck.gl/core';
import { ArcLayer } from '@deck.gl/layers';
import bbox from '@turf/bbox';
import { multiPoint } from '@turf/helpers';
import { LngLatBoundsLike } from 'maplibre-gl';
import { useCallback, useMemo } from 'react';
import { useDashboardContext } from '../../../../context/DashboardProvider';

// Seuil de diffusion : les flux de moins de 10 passagers ne sont pas affichés.
const PUBLICATION_THRESHOLD = 10;

export default function FluxMap({ title, contour }: TerritoryMapProps) {
  const { dashboard } = useDashboardContext();
  const params = [
    `code=${dashboard.params.code}`,
    `type=${dashboard.params.type}`,
    `observe=${dashboard.params.observe}`,
    `year=${dashboard.params.year}`
  ];
  const url = GetApiUrl('flux', params);
  const { data, error, loading } = useApi<FluxDataInterface[]>(url);
  const mapStyle = Config.get<string>('observatoire.mapStyle');
  const filteredData = useMemo(() => {
    return data ? data.filter(d=>d.passengers >= PUBLICATION_THRESHOLD) : []
  }, [data]);
  const table = useCallback(() => flowsTable(filteredData), [filteredData]);

  const analysis = useMemo(() => {
    return filteredData ? jenks(
      filteredData,
        'passengers',
        ['#000091', '#000091', '#000091', '#000091', '#000091'],
        [1, 3, 6, 12, 24],
      )
    : [];
  }, [filteredData]);

  const layer = new ArcLayer<FluxDataInterface>({
    id: 'flux-layer',
    data: filteredData,
    opacity: 0.3,
    pickable: true,
    getWidth: (d) => classWidth(d.passengers, analysis),
    getSourcePosition: (d) => [d.lng_1, d.lat_1],
    getTargetPosition: (d) => [d.lng_2, d.lat_2],
    getSourceColor: [0, 0, 145],
    getTargetColor: [0, 0, 145],
  });

  const fitBounds = () => {
    const coords = filteredData.map((d) => {
      return [
        [d.lng_1, d.lat_1],
        [d.lng_2, d.lat_2],
      ];
    })
    .reduce((acc, val) => acc.concat(val), []);
    const bounds = dashboard.params.code === 'XXXXX' ? [-5.225, 41.333, 9.55, 51.2] : bbox(multiPoint(coords));
    return  bounds as LngLatBoundsLike;
  };

  const tooltip = ({ object }: PickingInfo<FluxDataInterface>) =>
    object
      ? deckTooltip({
          title: `${object.ter_1} – ${object.ter_2}`,
          rows: [
            ["Passagers transportés", Number(object.passengers)],
            ["Distance parcourue", `${Math.round(Number(object.distance)).toLocaleString('fr-FR')} km`],
          ],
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
          title={title} 
          tooltip={tooltip} 
          mapStyle={mapStyle} 
          layers={[layer]} 
          bounds={fitBounds()}
          scrollZoom={false}
          legend={[
            {
              title: title,
              type:'interval',
              classes: getLegendClasses(analysis,'interval')
            }
          ]}
          download={{ data: filteredData, filename: "flux" }}
          table={table}
        />
      )}
    </>
  );
}
