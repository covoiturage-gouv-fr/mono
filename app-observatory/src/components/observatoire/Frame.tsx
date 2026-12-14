"use client";
import { downloadData } from "@/helpers/map";
import { FeatureCollection } from "geojson";
import { fr } from "@codegouvfr/react-dsfr";
import Link from "next/link";
import { ReactNode, useId, useMemo, useState } from "react";
import styles from "./Frame.module.scss";

/** Cellule liée : ouvre la page d'un territoire du tableau (descente d'échelle). */
export interface LinkCell {
  label: string;
  href: string;
}

/** Valeur suivie d'un badge DSFR (ex. « fort potentiel »). */
export interface BadgeCell {
  value: string;
  badge: string;
}

export type Cell = string | number | LinkCell | BadgeCell;

export interface DataTable {
  headers: string[];
  /** Première cellule de chaque ligne = en-tête de ligne. */
  rows: Cell[][];
}

/** Une fonction : le tableau n'est calculé qu'au dépliage (cartes à plusieurs milliers de lignes). */
export type DataTableSource = DataTable | (() => DataTable);

export interface Download {
  data: object[] | FeatureCollection;
  filename: string;
  type?: "csv" | "geojson";
}

const MESSAGES = {
  loading: "Chargement en cours…",
  error: "Un problème est survenu au chargement des données.",
  empty: "Pas de données disponibles.",
};

// Lignes par page des tableaux dépliables (cartes : plusieurs milliers de lignes).
const ROWS_PER_PAGE = 20;

const cell = (v: Cell) =>
  typeof v === "number" ? (
    v.toLocaleString("fr-FR")
  ) : typeof v === "string" ? (
    v
  ) : "badge" in v ? (
    <>
      <span className={fr.cx("fr-badge", "fr-badge--sm", "fr-badge--new", "fr-mr-1w")}>{v.badge}</span>
      {v.value}
    </>
  ) : (
    <Link href={v.href} scroll={false}>
      {v.label}
    </Link>
  );

/** Cadre commun des graphiques, cartes et tableaux de l'observatoire (maquette GEN-846). */
export type FrameState = keyof typeof MESSAGES;

export default function Frame(props: {
  /** Absent pour certains blocs du CMS : pas de titre ni de région nommée. */
  title?: string;
  /** Phrase de lecture sous le titre. */
  summary?: ReactNode;
  state?: FrameState;
  /** Équivalent texte du contenu, dépliable (RGAA 1.x). */
  table?: DataTableSource;
  /** Sans bordure ni marge intérieure (ex. glossaire dans le fil du texte). */
  borderless?: boolean;
  /** Contenu bord à bord, sans marge à gauche ni à droite (cartes). */
  fullWidth?: boolean;
  /** Le tableau est le contenu (tops) : affiché d'emblée, sans bouton. */
  tableOnly?: boolean;
  download?: Download;
  /** Boutons propres au bloc, en tête de la barre d'actions (ex. bascule tableau / carte). */
  actions?: ReactNode;
  children?: ReactNode;
}) {
  const id = useId().replace(/:/g, "");
  const [expanded, setExpanded] = useState(false);
  const open = props.tableOnly ?? expanded;
  const ready = !props.state;
  const toggleable = props.table !== undefined && !props.tableOnly;
  const actions = ready && (toggleable || props.download !== undefined || props.actions !== undefined);
  // Rendu seulement déplié : un tableau masqué de plusieurs milliers de lignes fige la page.
  const source = props.table;
  const table = useMemo(
    () => (ready && open && source ? (typeof source === "function" ? source() : source) : undefined),
    [ready, open, source],
  );
  // Les tableaux affichés d'emblée (tops, glossaire) restent entiers.
  // Page rattachée à son tableau : un nouveau tableau (autre période, autre territoire) repart de la première.
  const [pagination, setPagination] = useState<{ table?: DataTable; page: number }>({ page: 0 });
  const page = pagination.table === table ? pagination.page : 0;
  const setPage = (p: number) => setPagination({ table, page: p });
  const pages = table && !props.tableOnly ? Math.ceil(table.rows.length / ROWS_PER_PAGE) : 1;
  const rows = table && pages > 1 ? table.rows.slice(page * ROWS_PER_PAGE, (page + 1) * ROWS_PER_PAGE) : table?.rows;

  return (
    <section className={props.borderless ? styles.borderless : styles.frame} aria-labelledby={props.title ? `${id}-title` : undefined}>
      {props.title && (
        <h3 id={`${id}-title`} className={fr.cx("fr-h6", "fr-mb-1v")}>
          {props.title}
        </h3>
      )}
      {props.summary && <p className={styles.summary}>{props.summary}</p>}
      <div className={props.fullWidth ? `${styles.body} ${styles.fullWidth}` : styles.body}>{ready ? props.children : <p className={fr.cx("fr-mb-0")}>{MESSAGES[props.state!]}</p>}</div>
      {table && (
        <div
          id={`${id}-tableau`}
          className={fr.cx("fr-table", "fr-table--sm", "fr-table--multiline", "fr-mb-0", props.tableOnly ? "fr-table--no-caption" : "fr-mt-2w")}
        >
          <div className={fr.cx("fr-table__wrapper")}>
            <div className={fr.cx("fr-table__container")}>
              <div className={fr.cx("fr-table__content")}>
                <table>
                  <caption>{props.title ?? "Données"}</caption>
                  <thead>
                    <tr>
                      {table.headers.map((h) => (
                        <th key={h} scope="col">
                          {h}
                        </th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {rows!.map(([head, ...indicatorValuesById], i) => (
                      <tr key={i}>
                        <th scope="row">{cell(head)}</th>
                        {indicatorValuesById.map((v, j) => (
                          <td key={j}>{cell(v)}</td>
                        ))}
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          </div>
          {pages > 1 && <Pagination page={page} pages={pages} onChange={setPage} title={props.title} />}
        </div>
      )}
      {actions && (
        <div className={styles.footer}>
          {props.actions}
          {toggleable && (
            <button
              type="button"
              className={fr.cx("fr-btn", "fr-btn--tertiary-no-outline", "fr-btn--sm", "fr-btn--icon-left", "fr-icon-table-line")}
              aria-expanded={open}
              aria-controls={`${id}-tableau`}
              onClick={() => setExpanded((o) => !o)}
            >
              {open ? "Masquer le tableau" : "Voir les données en tableau"}
            </button>
          )}
          {props.download && (
            <button
              type="button"
              className={fr.cx("fr-btn", "fr-btn--tertiary-no-outline", "fr-btn--sm", "fr-btn--icon-left", "fr-icon-download-line")}
              onClick={() => downloadData(props.download!.filename, props.download!.data, props.download!.type ?? "csv")}
            >
              {/* Le nom accessible commence par le libellé visible (RGAA 6.1). */}
              Télécharger les données ({props.download.type === "geojson" ? "GeoJSON" : "CSV"}){props.title && <span className={fr.cx("fr-sr-only")}>{"\u00a0: "}{props.title}</span>}
            </button>
          )}
        </div>
      )}
    </section>
  );
}

function Pagination(props: { page: number; pages: number; onChange: (page: number) => void; title?: string }) {
  const { page, pages, onChange } = props;
  const link = (label: string, targetId: number, variant: string, disabled: boolean) => (
    <li>
      <button
        type="button"
        className={`${fr.cx("fr-pagination__link")} fr-pagination__link--${variant} fr-pagination__link--lg-label`}
        disabled={disabled}
        onClick={() => onChange(targetId)}
      >
        {label}
      </button>
    </li>
  );
  return (
    <nav className={fr.cx("fr-pagination", "fr-mt-2w")} aria-label={`Pagination${props.title ? ` : ${props.title}` : ""}`}>
      <ul className={fr.cx("fr-pagination__list")}>
        {link("Première page", 0, "first", page === 0)}
        {link("Page précédente", page - 1, "prev", page === 0)}
        <li>
          <span className={fr.cx("fr-pagination__link")} aria-live="polite">
            Page {page + 1} sur {pages}
          </span>
        </li>
        {link("Page suivante", page + 1, "next", page === pages - 1)}
        {link("Dernière page", pages - 1, "last", page === pages - 1)}
      </ul>
    </nav>
  );
}
