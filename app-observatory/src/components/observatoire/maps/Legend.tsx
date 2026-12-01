import { LegendInterface } from '@/interfaces/observatoire/componentsInterfaces';
import style from './Legend.module.scss';

const rgb = (c: number[]) => `rgb(${c[0]},${c[1]},${c[2]})`;

export default function Legend(props: LegendInterface) {
  const cercles = props.type === 'proportional_circles';
  // Même hauteur de pastille pour toutes les cases : les libellés restent alignés.
  const hauteur = Math.max(...props.classes.map((c) => (cercles ? c.width * 2 : c.width)), 12);

  return (
    <div role="group" aria-label={props.title} className={style.legende}>
      <div className={style.titre}>{props.title}</div>
      {props.subtitle && <div className={style.sous_titre}>{props.subtitle}</div>}
      <ul className={style.cases}>
        {props.classes.map((c, i) => (
          <li key={i} className={style.case}>
            <span className={style.pastille} style={{ height: `${hauteur}px`, alignItems: cercles ? 'flex-end' : 'center' }}>
              {cercles ? (
                <span
                  className={style.cercle}
                  style={{ width: `${c.width * 2}px`, height: `${c.width * 2}px`, backgroundColor: rgb(c.color) }}
                />
              ) : (
                <span
                  className={style.trait}
                  style={{ height: `${Math.max(c.width, 2)}px`, backgroundColor: rgb(c.color), opacity: props.opacity }}
                />
              )}
            </span>
            <span className={style.libelle}>{c.val}</span>
          </li>
        ))}
      </ul>
      {props.note && <div className={style.note}>{props.note}</div>}
    </div>
  );
}

/** Légendes sous la carte, côte à côte, rangées par `order`. */
export function Legendes({ legend }: { legend?: LegendInterface[] }) {
  if (!legend?.length) return null;
  const triees = [...legend].sort((a, b) => (a.order ?? 0) - (b.order ?? 0));
  return (
    <div className={style.legendes}>
      {triees.map((l, i) => (
        <Legend key={i} {...l} />
      ))}
    </div>
  );
}
