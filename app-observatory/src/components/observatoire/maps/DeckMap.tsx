'use client';
import { Config } from '@/config';
import { fitBounds, mapLocale, initialViewFor } from '@/helpers/map';
import { DeckMapInterface } from '@/interfaces/observatoire/componentsInterfaces';
import { FrCxArg, fr } from '@codegouvfr/react-dsfr';
import type { PickingInfo } from '@deck.gl/core';
import { MapboxOverlay, MapboxOverlayProps } from '@deck.gl/mapbox';
import 'maplibre-gl/dist/maplibre-gl.css';
import { useCallback, useEffect, useId, useRef } from 'react';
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

const DeckMap = (props: DeckMapInterface) => {
  const mapRef = useRef<MapRef>(null);
  // Recadre quand la bbox change de valeur, pas à chaque rendu (les cartes la recalculent à chaque fois).
  const framedBounds = useRef(JSON.stringify(props.bounds));
  useEffect(() => {
    const boundsKey = JSON.stringify(props.bounds);
    if (boundsKey === framedBounds.current) return;
    framedBounds.current = boundsKey;
    fitBounds(mapRef.current, props.bounds);
  }, [props.bounds]);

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

  return (
    <Frame title={props.title} state={props.state} table={props.table} download={props.download} fullWidth>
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
                initialViewState={initialViewFor(props.bounds, props.initialView)}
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
                  layers={props.layers}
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
