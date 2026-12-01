"use client";
import { downloadData } from "@/helpers/map";
import { FeatureCollection } from "geojson";
import { fr } from "@codegouvfr/react-dsfr";
import { ReactNode, useId, useMemo, useState } from "react";
import styles from "./Cadre.module.scss";

export interface Tableau {
  headers: string[];
  /** Première cellule de chaque ligne = en-tête de ligne. */
  rows: (string | number)[][];
  /** Nombre de lignes avant plafond, quand `rows` est tronqué. */
  total?: number;
}

/** Une fonction : le tableau n'est calculé qu'au dépliage (cartes à plusieurs milliers de lignes). */
export type TableauSource = Tableau | (() => Tableau);

export interface Telechargement {
  data: object[] | FeatureCollection;
  filename: string;
  type?: "csv" | "geojson";
}

const MESSAGES = {
  chargement: "Chargement en cours…",
  erreur: "Un problème est survenu au chargement des données.",
  vide: "Pas de données disponibles.",
};

const cellule = (v: string | number) => (typeof v === "number" ? v.toLocaleString("fr-FR") : v);

/** Cadre commun des graphiques, cartes et tableaux de l'observatoire (maquette GEN-846). */
export type EtatCadre = keyof typeof MESSAGES;

export default function Cadre(props: {
  /** Absent pour certains blocs du CMS : pas de titre ni de région nommée. */
  title?: string;
  /** Phrase de lecture sous le titre. */
  lecture?: ReactNode;
  etat?: EtatCadre;
  /** Équivalent texte du contenu, dépliable (RGAA 1.x). */
  tableau?: TableauSource;
  /** Sans bordure ni marge intérieure (ex. glossaire dans le fil du texte). */
  sansBordure?: boolean;
  /** Contenu bord à bord, sans marge à gauche ni à droite (cartes). */
  pleineLargeur?: boolean;
  /** Le tableau est le contenu (tops) : affiché d'emblée, sans bouton. */
  tableauSeul?: boolean;
  download?: Telechargement;
  children?: ReactNode;
}) {
  const id = useId().replace(/:/g, "");
  const [deplie, setDeplie] = useState(false);
  const ouvert = props.tableauSeul ?? deplie;
  const pret = !props.etat;
  const bascule = props.tableau !== undefined && !props.tableauSeul;
  const actions = pret && (bascule || props.download !== undefined);
  // Rendu seulement déplié : un tableau masqué de plusieurs milliers de lignes fige la page.
  const source = props.tableau;
  const tableau = useMemo(
    () => (pret && ouvert && source ? (typeof source === "function" ? source() : source) : undefined),
    [pret, ouvert, source],
  );

  return (
    <section className={props.sansBordure ? styles.sansBordure : styles.cadre} aria-labelledby={props.title ? `${id}-titre` : undefined}>
      {props.title && (
        <h3 id={`${id}-titre`} className={fr.cx("fr-h6", "fr-mb-1v")}>
          {props.title}
        </h3>
      )}
      {props.lecture && <p className={styles.lecture}>{props.lecture}</p>}
      <div className={props.pleineLargeur ? `${styles.corps} ${styles.pleineLargeur}` : styles.corps}>{pret ? props.children : <p className={fr.cx("fr-mb-0")}>{MESSAGES[props.etat!]}</p>}</div>
      {actions && (
        <div className={styles.pied}>
          {bascule && (
            <button
              type="button"
              className={fr.cx("fr-btn", "fr-btn--tertiary-no-outline", "fr-btn--sm", "fr-btn--icon-left", "fr-icon-table-line")}
              aria-expanded={ouvert}
              aria-controls={`${id}-tableau`}
              onClick={() => setDeplie((o) => !o)}
            >
              {ouvert ? "Masquer le tableau" : "Voir les données en tableau"}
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
      {tableau && (
        <div
          id={`${id}-tableau`}
          className={fr.cx("fr-table", "fr-table--sm", "fr-table--multiline", "fr-mb-0", props.tableauSeul ? "fr-table--no-caption" : "fr-mt-2w")}
        >
          <div className={fr.cx("fr-table__wrapper")}>
            <div className={fr.cx("fr-table__container")}>
              <div className={fr.cx("fr-table__content")}>
                <table>
                  <caption>{props.title ?? "Données"}</caption>
                  <thead>
                    <tr>
                      {tableau.headers.map((h) => (
                        <th key={h} scope="col">
                          {h}
                        </th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {tableau.rows.map(([tete, ...valeurs], i) => (
                      <tr key={i}>
                        <th scope="row">{cellule(tete)}</th>
                        {valeurs.map((v, j) => (
                          <td key={j}>{cellule(v)}</td>
                        ))}
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          </div>
          {tableau.total !== undefined && tableau.total > tableau.rows.length && (
            <p className={fr.cx("fr-text--sm", "fr-mb-0")}>
              {cellule(tableau.rows.length)} premières lignes sur {cellule(tableau.total)}.
              {props.download && " Données complètes : « Télécharger les données »."}
            </p>
          )}
        </div>
      )}
    </section>
  );
}
