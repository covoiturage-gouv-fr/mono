import { Popup } from 'react-map-gl/maplibre';
import MapTooltip, { MapTooltipProps } from './MapTooltip';
import style from './MapTooltip.module.scss';
import { useEscapeDismiss } from './useEscapeDismiss';

/** Popup MapLibre au survol, habillée comme les tooltips deck.gl. */
export default function MaplibreTooltip(props: MapTooltipProps & { longitude: number; latitude: number }) {
  // Les coordonnées suivent la souris : seul le contenu identifie l'élément survolé.
  const dismissed = useEscapeDismiss(JSON.stringify([props.title, props.rows]));
  if (dismissed) return null;
  return (
    <Popup
      longitude={props.longitude}
      latitude={props.latitude}
      closeButton={false}
      closeOnClick={false}
      offset={12}
      maxWidth="none"
      className={style.popup}
    >
      <MapTooltip title={props.title} rows={props.rows} />
    </Popup>
  );
}
