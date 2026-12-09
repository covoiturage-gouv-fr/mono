import { LegendInterface } from '@/interfaces/observatoire/componentsInterfaces';
import style from './Legend.module.scss';

const rgb = (c: number[]) => `rgb(${c[0]},${c[1]},${c[2]})`;

const LINE_HEIGHT = 13;

/**
 * Cercles concentriques posés sur la même base. Du sommet de chaque cercle part un trait horizontal ;
 * si le libellé doit descendre pour ne pas toucher le précédent, il se décale sous la fin de son trait.
 */
function NestedCircles({ classes }: { classes: LegendInterface['classes'] }) {
  const sortedClasses = [...classes].sort((a, b) => b.width - a.width);
  const r = sortedClasses[0]?.width ?? 0;
  // Marge haute : le libellé du plus grand cercle est centré sur son sommet.
  const base = 8 + 2 * r;
  const xLabel = 2 * r + 18;
  const tops = sortedClasses.map((c) => base - 2 * c.width);
  const ys = tops.reduce<number[]>((acc, y) => [...acc, acc.length ? Math.max(y, acc[acc.length - 1] + LINE_HEIGHT) : y], []);

  return (
    <>
      {/* Le dessin est masqué aux lecteurs d'écran : ils lisent ces valeurs (RGAA 1.2). */}
      <ul className="fr-sr-only">
        {sortedClasses.map((c, i) => (
          <li key={i}>{c.val}</li>
        ))}
      </ul>
      <svg className={style.circles} width={xLabel + 80} height={Math.max(base, ys[ys.length - 1] ?? 0) + 8} aria-hidden="true">
      {sortedClasses.map((c, i) => (
        <circle key={i} cx={r + 1} cy={base - c.width} r={c.width} fill={rgb(c.color)} className={style.circle} />
      ))}
      {sortedClasses.map((c, i) => (
        <g key={i}>
          <line x1={r + 1} y1={tops[i]} x2={xLabel - 4} y2={tops[i]} className={style.reminder} />
          <text x={xLabel} y={ys[i]} dominantBaseline="middle">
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
  const height = Math.max(...props.classes.map((c) => c.width), 12);

  return (
    <div role="group" aria-label={props.title} className={style.legend}>
      <div className={style.title}>{props.title}</div>
      {props.subtitle && <div className={style.subtitle}>{props.subtitle}</div>}
      {props.type === 'proportional_circles' ? (
        <NestedCircles classes={props.classes} />
      ) : (
        <ul className={style.items}>
          {props.classes.map((c, i) => (
            <li key={i} className={style.item}>
              <span className={style.swatch} style={{ height: `${height}px` }}>
                <span
                  className={style.line}
                  style={{ height: `${Math.max(c.width, 2)}px`, backgroundColor: rgb(c.color), opacity: props.opacity }}
                />
              </span>
              <span className={style.label}>{c.val}</span>
            </li>
          ))}
        </ul>
      )}
      {props.note && <div className={style.note}>{props.note}</div>}
    </div>
  );
}

/** Légendes sous la carte, côte à côte, rangées par `order`. */
export function Legends({ legend }: { legend?: LegendInterface[] }) {
  if (!legend?.length) return null;
  const sortedRows = [...legend].sort((a, b) => (a.order ?? 0) - (b.order ?? 0));
  return (
    <div className={style.legends}>
      {sortedRows.map((l, i) => (
        <Legend key={i} {...l} />
      ))}
    </div>
  );
}
