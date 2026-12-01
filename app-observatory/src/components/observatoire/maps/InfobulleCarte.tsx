import { Popup } from 'react-map-gl/maplibre';
import Infobulle, { InfobulleProps } from './Infobulle';
import style from './Infobulle.module.scss';

/** Popup MapLibre au survol, habillée comme les tooltips deck.gl. */
export default function InfobulleCarte(props: InfobulleProps & { longitude: number; latitude: number }) {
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
      <Infobulle titre={props.titre} lignes={props.lignes} />
    </Popup>
  );
}
