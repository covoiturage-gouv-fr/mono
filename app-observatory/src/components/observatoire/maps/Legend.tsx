import { LegendInterface } from '@/interfaces/observatoire/componentsInterfaces';
import style from './Legend.module.scss';

const rgb = (c: number[]) => `rgb(${c[0]},${c[1]},${c[2]})`;

const INTERLIGNE = 13;

/**
 * Cercles concentriques posés sur la même base. Du sommet de chaque cercle part un trait horizontal ;
 * si le libellé doit descendre pour ne pas toucher le précédent, il se décale sous la fin de son trait.
 */
function CerclesImbriques({ classes }: { classes: LegendInterface['classes'] }) {
  const tries = [...classes].sort((a, b) => b.width - a.width);
  const r = tries[0]?.width ?? 0;
  // Marge haute : le libellé du plus grand cercle est centré sur son sommet.
  const base = 8 + 2 * r;
  const xLibelle = 2 * r + 18;
  const sommets = tries.map((c) => base - 2 * c.width);
  const ys = sommets.reduce<number[]>((acc, y) => [...acc, acc.length ? Math.max(y, acc[acc.length - 1] + INTERLIGNE) : y], []);

  return (
    <>
      {/* Le dessin est masqué aux lecteurs d'écran : ils lisent ces valeurs (RGAA 1.2). */}
      <ul className="fr-sr-only">
        {tries.map((c, i) => (
          <li key={i}>{c.val}</li>
        ))}
      </ul>
      <svg className={style.cercles} width={xLibelle + 80} height={Math.max(base, ys[ys.length - 1] ?? 0) + 8} aria-hidden="true">
      {tries.map((c, i) => (
        <circle key={i} cx={r + 1} cy={base - c.width} r={c.width} fill={rgb(c.color)} className={style.cercle} />
      ))}
      {tries.map((c, i) => (
        <g key={i}>
          <line x1={r + 1} y1={sommets[i]} x2={xLibelle - 4} y2={sommets[i]} className={style.rappel} />
          <text x={xLibelle} y={ys[i]} dominantBaseline="middle">
            {c.val}
          </text>
        </g>
      ))}
      </svg>
    </>
  );
}

export default function Legend(props: LegendInterface) {
  // Même hauteur de pastille pour toutes les cases : les libellés restent alignés.
  const hauteur = Math.max(...props.classes.map((c) => c.width), 12);

  return (
    <div role="group" aria-label={props.title} className={style.legende}>
      <div className={style.titre}>{props.title}</div>
      {props.subtitle && <div className={style.sous_titre}>{props.subtitle}</div>}
      {props.type === 'proportional_circles' ? (
        <CerclesImbriques classes={props.classes} />
      ) : (
        <ul className={style.cases}>
          {props.classes.map((c, i) => (
            <li key={i} className={style.case}>
              <span className={style.pastille} style={{ height: `${hauteur}px` }}>
                <span
                  className={style.trait}
                  style={{ height: `${Math.max(c.width, 2)}px`, backgroundColor: rgb(c.color), opacity: props.opacity }}
                />
              </span>
              <span className={style.libelle}>{c.val}</span>
            </li>
          ))}
        </ul>
      )}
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
