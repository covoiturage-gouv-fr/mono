import type { CSSProperties } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import style from './Infobulle.module.scss';

export type LigneInfobulle = [string, string | number | null | undefined];

export interface InfobulleProps {
  titre: string;
  lignes?: LigneInfobulle[];
}

const valeur = (v: string | number) => (typeof v === 'number' ? v.toLocaleString('fr-FR') : v);

/** Contenu commun des infobulles de toutes les cartes (popups MapLibre et tooltips deck.gl). */
export default function Infobulle({ titre, lignes = [] }: InfobulleProps) {
  const affichees = lignes.filter(([, v]) => v !== undefined && v !== null && v !== '');
  return (
    <div className={style.infobulle}>
      <p className={style.titre}>{titre}</p>
      {affichees.length > 0 && (
        <dl className={style.lignes}>
          {affichees.map(([label, v]) => (
            <div key={label} className={style.ligne}>
              <dt>{label}</dt>
              <dd>{valeur(v!)}</dd>
            </div>
          ))}
        </dl>
      )}
    </div>
  );
}

// deck.gl pose sur son conteneur un style sombre par défaut ; l'infobulle porte le sien.
const conteneurDeck: CSSProperties = {
  backgroundColor: 'transparent',
  padding: '0',
  color: 'inherit',
  fontFamily: 'inherit',
  fontSize: 'inherit',
};

/** Tooltip deck.gl (HTML attendu) : même balisage que l'infobulle React, texte échappé par React. */
export const infobulleDeck = (props: InfobulleProps) => ({
  html: renderToStaticMarkup(<Infobulle {...props} />),
  // deck.gl remplace sa classe par celle-ci : on garde deck-tooltip, que DeckMap cible pour Échap.
  className: `deck-tooltip ${style.deck}`,
  style: conteneurDeck,
});
