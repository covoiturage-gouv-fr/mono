'use client';
import { Config } from '@/config';
import { contourBounds, CONTOUR_COLOR, CONTOUR_DASH, CONTOUR_HALO_COLOR, CONTOUR_HALO_WIDTH, CONTOUR_WIDTH } from '@/helpers/contour';
import { fitBounds, mapLocale, initialViewFor } from '@/helpers/map';
import { MapInterface } from '@/interfaces/observatoire/componentsInterfaces';
import { FrCxArg, fr } from '@codegouvfr/react-dsfr';
import 'maplibre-gl/dist/maplibre-gl.css';
import { useCallback, useEffect, useId, useRef, useState } from 'react';
import Map, { FullscreenControl, Layer, MapRef, NavigationControl, Source } from 'react-map-gl/maplibre';
import Frame from '../Frame';
import { Legends } from './Legend';
import style from './Legend.module.scss';

const AppMap = (props: MapInterface) => {
  const mapRef = useRef<MapRef>(null);
  const bounds = contourBounds(props.contour, props.bounds);
  // Recadre quand la bbox change de valeur, pas à chaque rendu (les cartes la recalculent à chaque fois).
  const framedBounds = useRef(JSON.stringify(bounds));
  useEffect(() => {
    const boundsKey = JSON.stringify(bounds);
    if (boundsKey === framedBounds.current) return;
    framedBounds.current = boundsKey;
    fitBounds(mapRef.current, bounds);
  }, [bounds]);
  
  const [cursor, setCursor] = useState<string>('');
  const defaultOnMouseEnter = useCallback(() => setCursor('pointer'), []);
  const defaultOnMouseLeave = useCallback(() => setCursor(''), []);

  const inRange = (value: number, min: number, max: number) => {
    return Math.trunc(value) >=min && Math.trunc(value) <= max ? true : false;
  }
  const sidebarClass = props.sidebarWidth && inRange(props.sidebarWidth,1,12) ? `fr-col-md-${Math.trunc(props.sidebarWidth)}` as FrCxArg : undefined;
  const mapClass = props.sidebarWidth && inRange(props.sidebarWidth,1,12) ? `fr-col-md-${12 - Math.trunc(props.sidebarWidth)}` as FrCxArg : undefined;
  
  // Plein écran sur carte + légendes : sinon la légende, hors de la carte, disparaît en plein écran.
  const containerId = `carte-${useId().replace(/:/g, '')}`;

  return (
    <Frame title={props.title} state={props.state} table={props.table} download={props.download} fullWidth>
      <div className={fr.cx('fr-grid-row','fr-grid-row--gutters')}>
        {props.sidebar && props.sidebarPosition == 'left' &&
          <div className={fr.cx('fr-col-12', sidebarClass)}>
            {props.sidebar}
          </div>
        }
        <div className={fr.cx('fr-col-12', mapClass)}>
          <div id={containerId} className={style.container}>
            <div className={style.map}>
              <Map
                ref={mapRef}
                initialViewState={initialViewFor(bounds, props.initialView)}
                style={{
                  width: props.width ?? '100%',
                  height: props.height ?? '60vh',
                }}
                mapStyle={props.mapStyle}
                locale={mapLocale(props.title)}
                attributionControl={{ customAttribution: Config.get<string>('observatoire.mapAttribution') }}
                workerUrl="/maplibre-gl-worker.mjs"
                scrollZoom={props.scrollZoom}
                cursor={props.cursor === undefined || props.cursor === '' ? cursor : props.cursor}
                onMouseEnter={props.onMouseEnter ?? defaultOnMouseEnter}
                onMouseLeave={props.onMouseLeave ?? defaultOnMouseLeave}
                onMouseMove={props.onMouseMove}
                onClick={props.onClick}
                interactiveLayerIds={props.interactiveLayerIds}
              >
                <NavigationControl />
                <FullscreenControl containerId={containerId} />
                {props.children}
                {props.contour && (
                  <Source id="contour" type="geojson" data={props.contour}>
                    <Layer id="contour-halo" type="line" paint={{ 'line-color': CONTOUR_HALO_COLOR, 'line-width': CONTOUR_HALO_WIDTH }} />
                    <Layer id="contour" type="line" paint={{ 'line-color': CONTOUR_COLOR, 'line-width': CONTOUR_WIDTH, 'line-dasharray': CONTOUR_DASH }} />
                  </Source>
                )}
              </Map>
            </div>
            <Legends legend={props.legend} />
          </div>
        </div>
        {props.sidebar && props.sidebarPosition == 'right' &&
          <div className={fr.cx('fr-col-12', sidebarClass)}>
            {props.sidebar}
          </div>
        }
      </div>
    </Frame>
  );
};

export default AppMap;
