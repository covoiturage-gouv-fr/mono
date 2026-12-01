import { Popup } from 'react-map-gl/maplibre';
import Infobulle, { InfobulleProps } from './Infobulle';
import style from './Infobulle.module.scss';
import { useEscapeDismiss } from './useEscapeDismiss';

/** Popup MapLibre au survol, habillée comme les tooltips deck.gl. */
export default function InfobulleCarte(props: InfobulleProps & { longitude: number; latitude: number }) {
  // Les coordonnées suivent la souris : seul le contenu identifie l'élément survolé.
  const dismissed = useEscapeDismiss(JSON.stringify([props.titre, props.lignes]));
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
      <Infobulle titre={props.titre} lignes={props.lignes} />
    </Popup>
  );
}
