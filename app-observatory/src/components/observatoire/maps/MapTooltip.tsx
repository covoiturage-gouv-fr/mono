import type { CSSProperties } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import style from './MapTooltip.module.scss';

export type MapTooltipRow = [string, string | number | null | undefined];

export interface MapTooltipProps {
  title: string;
  rows?: MapTooltipRow[];
}

const indicatorValue = (v: string | number) => (typeof v === 'number' ? v.toLocaleString('fr-FR') : v);

/** Contenu commun des infobulles de toutes les cartes (popups MapLibre et tooltips deck.gl). */
export default function MapTooltip({ title, rows = [] }: MapTooltipProps) {
  const shownRows = rows.filter(([, v]) => v !== undefined && v !== null && v !== '');
  return (
    <div className={style.tooltip}>
      <p className={style.title}>{title}</p>
      {shownRows.length > 0 && (
        <dl className={style.rows}>
          {shownRows.map(([label, v]) => (
            <div key={label} className={style.row}>
              <dt>{label}</dt>
              <dd>{indicatorValue(v!)}</dd>
            </div>
          ))}
        </dl>
      )}
    </div>
  );
}

// deck.gl pose sur son conteneur un style sombre par défaut ; l'infobulle porte le sien.
const deckTooltipStyle: CSSProperties = {
  backgroundColor: 'transparent',
  padding: '0',
  color: 'inherit',
  fontFamily: 'inherit',
  fontSize: 'inherit',
};

/** Tooltip deck.gl (HTML attendu) : même balisage que l'infobulle React, texte échappé par React. */
export const deckTooltip = (props: MapTooltipProps) => ({
  html: renderToStaticMarkup(<MapTooltip {...props} />),
  // deck.gl remplace sa classe par celle-ci : on garde deck-tooltip, que DeckMap cible pour Échap.
  className: `deck-tooltip ${style.deck}`,
  style: deckTooltipStyle,
});
