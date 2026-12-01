'use client';
import { Config } from '@/config';
import { fitBounds, vueInitiale } from '@/helpers/map';
import { DeckMapInterface } from '@/interfaces/observatoire/componentsInterfaces';
import { FrCxArg, fr } from '@codegouvfr/react-dsfr';
import { MapboxOverlay, MapboxOverlayProps } from '@deck.gl/mapbox';
import 'maplibre-gl/dist/maplibre-gl.css';
import { useEffect, useId, useRef } from 'react';
import { FullscreenControl, Map, MapRef, NavigationControl, useControl } from 'react-map-gl/maplibre';
import Cadre from '../Cadre';
import { Legendes } from './Legend';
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
  const cadrage = useRef(JSON.stringify(props.bounds));
  useEffect(() => {
    const cle = JSON.stringify(props.bounds);
    if (cle === cadrage.current) return;
    cadrage.current = cle;
    fitBounds(mapRef.current, props.bounds);
  }, [props.bounds]);

  const inRange = (value: number, min: number, max: number) => {
    return Math.trunc(value) >=min && Math.trunc(value) <= max ? true : false;
  }
  const sidebarClass = props.sidebarWidth && inRange(props.sidebarWidth,1,12) ? `fr-col-md-${Math.trunc(props.sidebarWidth)}` as FrCxArg : undefined;
  const mapClass = props.sidebarWidth && inRange(props.sidebarWidth,1,12) ? `fr-col-md-${12 - Math.trunc(props.sidebarWidth)}` as FrCxArg : undefined;

  // Plein écran sur carte + légendes : sinon la légende, hors de la carte, disparaît en plein écran.
  const conteneurId = `carte-${useId().replace(/:/g, '')}`;

  return (
    <Cadre title={props.title} etat={props.etat} tableau={props.tableau} download={props.download} pleineLargeur>
      <div className={fr.cx('fr-grid-row','fr-grid-row--gutters')}>
        {props.sidebar && props.sidebarPosition == 'left' &&
          <div className={fr.cx('fr-col', sidebarClass)}>
            {props.sidebar}
          </div>
        }
        <div className={fr.cx('fr-col', mapClass)} tabIndex={0}>
          <div id={conteneurId} className={style.conteneur}>
            <div className={style.carte}>
              <Map
                ref={mapRef}
                initialViewState={vueInitiale(props.bounds, props.initialView)}
                style={{
                  width: props.width ?? '100%',
                  height: props.height ?? '60vh',
                }}
                mapStyle={props.mapStyle}
                attributionControl={{ customAttribution: Config.get<string>('observatoire.mapAttribution') }}
                workerUrl="/maplibre-gl-worker.mjs"
                scrollZoom={props.scrollZoom}
              >
                <DeckGLOverlay layers={props.layers} getTooltip={props.tooltip} />
                <NavigationControl />
                <FullscreenControl containerId={conteneurId} />
              </Map>
            </div>
            <Legendes legend={props.legend} />
          </div>
        </div>
        {props.sidebar && props.sidebarPosition == 'right' &&
          <div className={fr.cx('fr-col', sidebarClass)}>
            {props.sidebar}
          </div>
        }
      </div>
    </Cadre>
  );
};

export default DeckMap;
