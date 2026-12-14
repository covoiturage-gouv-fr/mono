'use client';
import { Config } from '@/config';
import { contourBounds, CONTOUR_COLOR, CONTOUR_DASH, CONTOUR_HALO_COLOR, CONTOUR_HALO_WIDTH, CONTOUR_WIDTH } from '@/helpers/contour';
import { PathStyleExtension } from '@deck.gl/extensions';
import { fitBounds, mapLocale, initialViewFor } from '@/helpers/map';
import { DeckMapInterface } from '@/interfaces/observatoire/componentsInterfaces';
import { FrCxArg, fr } from '@codegouvfr/react-dsfr';
import type { PickingInfo } from '@deck.gl/core';
import { GeoJsonLayer } from '@deck.gl/layers';
import type { Geometry } from 'geojson';
import { MapboxOverlay, MapboxOverlayProps } from '@deck.gl/mapbox';
import 'maplibre-gl/dist/maplibre-gl.css';
import { useCallback, useEffect, useId, useMemo, useRef } from 'react';
import { FullscreenControl, Map, MapRef, NavigationControl, useControl } from 'react-map-gl/maplibre';
import Frame from '../Frame';
import { Legends } from './Legend';
import style from './Legend.module.scss';

function DeckGLOverlay(
  props: MapboxOverlayProps & {
    interleaved?: boolean;
  },
) {
  const overlay = useControl<MapboxOverlay>(() => new MapboxOverlay(props));
  overlay.setProps(props);
  return null;
}

const hexToRgb = (hex: string): [number, number, number] => [
  parseInt(hex.slice(1, 3), 16),
  parseInt(hex.slice(3, 5), 16),
  parseInt(hex.slice(5, 7), 16),
];

const contourLayer = (id: string, color: string, width: number, contour: Geometry, dashed = false) =>
  new GeoJsonLayer({
    id,
    data: contour,
    filled: false,
    getLineColor: hexToRgb(color),
    lineWidthUnits: 'pixels',
    getLineWidth: width,
    pickable: false,
    ...(dashed && {
      extensions: [new PathStyleExtension({ dash: true })],
      getDashArray: CONTOUR_DASH,
      dashJustified: true,
    }),
  });

const DeckMap = (props: DeckMapInterface) => {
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

  const inRange = (value: number, min: number, max: number) => {
    return Math.trunc(value) >=min && Math.trunc(value) <= max ? true : false;
  }
  const sidebarClass = props.sidebarWidth && inRange(props.sidebarWidth,1,12) ? `fr-col-md-${Math.trunc(props.sidebarWidth)}` as FrCxArg : undefined;
  const mapClass = props.sidebarWidth && inRange(props.sidebarWidth,1,12) ? `fr-col-md-${12 - Math.trunc(props.sidebarWidth)}` as FrCxArg : undefined;

  // Plein écran sur carte + légendes : sinon la légende, hors de la carte, disparaît en plein écran.
  const containerId = `carte-${useId().replace(/:/g, '')}`;
  // deck.gl donne à son canevas l'id fixe « deckgl-overlay » et le rend focusable sans nom ni contour :
  // id unique par carte, et hors de l'ordre de tabulation (la carte MapLibre porte déjà le focus clavier).
  const deckId = `${containerId}-deck`;

  // Échap masque l'infobulle sans bouger la souris (RGAA 10.13), jusqu'au survol d'un autre élément.
  // deck.gl affiche son infobulle hors de React : on la masque dans le DOM et on la retient au survol suivant.
  const hovered = useRef<unknown>(null);
  const dismissed = useRef<unknown>(null);
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key !== 'Escape' || !hovered.current) return;
      dismissed.current = hovered.current;
      document.querySelector<HTMLElement>(`#${containerId} .deck-tooltip`)?.style.setProperty('display', 'none');
    };
    document.addEventListener('keydown', onKeyDown);
    return () => document.removeEventListener('keydown', onKeyDown);
  }, [containerId]);
  const { tooltip } = props;
  const getTooltip = useCallback(
    (info: PickingInfo) => {
      hovered.current = info.object ?? null;
      if (!info.object || info.object === dismissed.current) return null;
      dismissed.current = null;
      return tooltip?.(info) ?? null;
    },
    [tooltip],
  );

  const { layers, contour } = props;
  const allLayers = useMemo(
    () =>
      contour
        ? [
            ...(layers ?? []),
            contourLayer('contour-halo', CONTOUR_HALO_COLOR, CONTOUR_HALO_WIDTH, contour),
            contourLayer('contour', CONTOUR_COLOR, CONTOUR_WIDTH, contour, true),
          ]
        : layers,
    [layers, contour],
  );

  return (
    <Frame title={props.title} state={props.state} table={props.table} download={props.download} actions={props.actions} fullWidth>
      <div className={fr.cx('fr-grid-row','fr-grid-row--gutters')}>
        {props.sidebar && props.sidebarPosition == 'left' &&
          <div className={fr.cx('fr-col', sidebarClass)}>
            {props.sidebar}
          </div>
        }
        <div className={fr.cx('fr-col', mapClass)}>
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
              >
                <DeckGLOverlay
                  id={deckId}
                  layers={allLayers}
                  getTooltip={getTooltip}
                  onLoad={() => document.getElementById(deckId)?.setAttribute('tabindex', '-1')}
                />
                <NavigationControl />
                <FullscreenControl containerId={containerId} />
              </Map>
            </div>
            <Legends legend={props.legend} />
          </div>
        </div>
        {props.sidebar && props.sidebarPosition == 'right' &&
          <div className={fr.cx('fr-col', sidebarClass)}>
            {props.sidebar}
          </div>
        }
      </div>
    </Frame>
  );
};

export default DeckMap;
