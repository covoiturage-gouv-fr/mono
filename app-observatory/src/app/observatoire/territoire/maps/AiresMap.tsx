import type { TerritoryMapProps } from '@/interfaces/observatoire/componentsInterfaces';
import MaplibreTooltip from '@/components/observatoire/maps/MaplibreTooltip';
import { parkingAreasTable } from '@/helpers/mapTables';
import { hexToRgb } from '@/helpers/analysis';
import { MAP_CATEGORICAL, MAP_OTHER } from '@/helpers/palettes';
import Frame from '@/components/observatoire/Frame';
import AppMap from '@/components/observatoire/maps/Map';
import { Config } from '@/config';
import { OBSERVATORY_API_URL } from '@/helpers/api';
import { useApi } from '@/hooks/useApi';
import { useSwitchFilters } from '@/hooks/useSwitchFilters';
import { ClasseInterface } from '@/interfaces/observatoire/componentsInterfaces';
import type { AiresCovoiturageDataInterface } from '@/interfaces/observatoire/dataInterfaces';
import { SwitchFilterInterface } from '@/interfaces/observatoire/helpersInterfaces';
import { fr } from '@codegouvfr/react-dsfr';
import ToggleSwitch from '@codegouvfr/react-dsfr/ToggleSwitch';
import bbox from '@turf/bbox';
import { feature, featureCollection } from '@turf/helpers';
import { ExpressionSpecification, LngLatBoundsLike, MapLayerMouseEvent } from 'maplibre-gl';
import { useCallback, useMemo, useState } from 'react';
import { LayerProps, Layer, Source } from 'react-map-gl/maplibre';
import { useDashboardContext } from '../../../../context/DashboardProvider';

const AREA_TYPES = [
  'Supermarché',
  'Parking',
  'Aire de covoiturage',
  'Délaissé routier',
  'Auto-stop',
  'Parking relais',
  'Sortie d\'autoroute',
];

const AREA_COLOR: ExpressionSpecification = [
  'match',
  ['get', 'type'],
  AREA_TYPES[0],
  MAP_CATEGORICAL[0],
  ...AREA_TYPES.slice(1).flatMap((t, i) => [t, MAP_CATEGORICAL[i + 1]]),
  MAP_OTHER,
];

export default function AiresCovoiturageMap({ title, contour }: TerritoryMapProps) {
  const { dashboard } = useDashboardContext();
  const mapTitle = title;
  const url = `${OBSERVATORY_API_URL}/aires-covoiturage?code=${dashboard.params.code}&type=${dashboard.params.type}`;
  
  const defaultFilters: SwitchFilterInterface[] = [
    {name:'Supermarché', active:true},
    {name:'Parking', active:true},
    {name:'Aire de covoiturage', active:true},
    {name:'Délaissé routier', active:true},
    {name:'Auto-stop', active:true},
    {name:'Parking relais', active:true},
    {name:'Sortie d\'autoroute', active:true},
    {name:'Autres',active:true},
  ];
  const { switchFilters, onChangeSwitchFilter } = useSwitchFilters(defaultFilters);

  const { data, error, loading } = useApi<AiresCovoiturageDataInterface[]>(url);
  const table = useCallback(() => parkingAreasTable(data ?? []), [data]);

  const geojson = useMemo(()=>{
    const features = data ? data.map((d) =>
      feature(d.geom, { ...d, ...{ geom: undefined }}),
    ) : [];
    const activeFilters = switchFilters.filter(f => f.active === true).map(s => s.name);
    return featureCollection(features.filter(f => activeFilters.includes(f.properties.type)));
  }, [switchFilters, data]);

  const layer: LayerProps = {
    id: 'aires',
    source:'aires',
    type: 'circle',
    paint: {
      'circle-radius': {
        'type': 'exponential',
        'stops': [
          [5, 3],
          [10,10],
          [15,15],
          [22, 50],
        ]
      },   
      'circle-color': AREA_COLOR,
      'circle-stroke-color': 'white',
      'circle-stroke-width': 1,
      'circle-opacity': 0.8
    },
  };

  const mapStyle = Config.get<string>('observatoire.mapStyle');

  const classes: ClasseInterface[] = [
    ...AREA_TYPES.map((t, i) => ({ color: hexToRgb(MAP_CATEGORICAL[i]), val: t, width: 10 })),
    { color: hexToRgb(MAP_OTHER), val: 'Autres', width: 10 },
  ];

  const bounds = useMemo(() => {
    const bounds = dashboard.params.code === 'XXXXX' ? [-5.225, 41.333, 9.55, 51.2] : bbox(geojson);
    return bounds as LngLatBoundsLike;
  },[dashboard.params.code, geojson]);

  const [hoverInfo, setHoverInfo] = useState<{
    longitude: number,
    latitude: number,
    properties: AiresCovoiturageDataInterface
  } | undefined>();
  const [cursor, setCursor] = useState<string>('');
  const onMouseEnter = useCallback((e:MapLayerMouseEvent) => {
    setCursor('pointer');
    setHoverInfo({
      longitude: e.lngLat.lng,
      latitude: e.lngLat.lat,
      properties: e.features![0].properties as AiresCovoiturageDataInterface
    });
  }, []);
  const onMouseLeave = useCallback(() => {
    setCursor('');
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
          legend={
            [
              {
                title:`${geojson ? geojson.features.length+1 : ''} aires de covoiturages`,
                type:'categories',
                classes: classes,
              },
            ]
          }
          sidebar={switchFilters.map((s,i) =>(
            <ul key={i} className={fr.cx('fr-toggle__list')}>
              <li>
                <ToggleSwitch 
                  className={fr.cx('fr-toggle--border-bottom')}
                  label={s.name}
                  labelPosition='left'
                  showCheckedHint={false}
                  checked={s.active}
                  onChange={checked => onChangeSwitchFilter({name: s.name, active: checked})}
                />
              </li>
            </ul>
          ))}
          sidebarPosition='right'
          sidebarWidth={3}
          interactiveLayerIds={['aires']}
          cursor={cursor}
          onMouseEnter={onMouseEnter}
          onMouseLeave={onMouseLeave}
          download={{ data: geojson, filename: "aires_de_covoiturage", type: "geojson" }}
          table={table}
        >
          <Source id='aires' type='geojson' data={geojson}>
            <Layer {...layer} />
            {hoverInfo && (
              <MaplibreTooltip
                longitude={hoverInfo.longitude}
                latitude={hoverInfo.latitude}
                title={hoverInfo.properties.nom_lieu ?? 'Aire sans nom'}
                rows={[
                  ['Commune', hoverInfo.properties.com_lieu],
                  ['Type', hoverInfo.properties.type],
                  ['Places', hoverInfo.properties.nbre_pl],
                  ['Places PMR', hoverInfo.properties.nbre_pmr],
                  ['Horaires', hoverInfo.properties.horaires],
                  ['Mise à jour', hoverInfo.properties.date_maj && new Date(hoverInfo.properties.date_maj).toLocaleDateString('fr-FR')],
                ]}
              />
            )}
          </Source>
        </AppMap>
      )}
    </>
  );
}