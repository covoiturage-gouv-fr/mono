"use client";
import { OBSERVATORY_API_URL } from "@/helpers/api";
import {
  formatValeur,
  IndicateurId,
  indicateurs,
  Valeurs,
  valeursIndicateurs,
  variation,
} from "@/helpers/indicateurs";
import {
  Comparaison,
  periodeApi,
  periodeLabel,
  periodeReference,
} from "@/helpers/territoireUrl";
import { useApi } from "@/hooks/useApi";
import { KeyFiguresDataInterface } from "@/interfaces/observatoire/dataInterfaces";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";
import { fr } from "@codegouvfr/react-dsfr";
import Badge from "@codegouvfr/react-dsfr/Badge";
import { useId } from "react";
import styles from "./Dashboard.module.scss";

const keyfiguresUrl = (code: string, type: PerimeterType, periode: string | undefined) => {
  if (!periode) return null;
  const params = new URLSearchParams({ code, type, direction: "both" });
  for (const [k, v] of Object.entries(periodeApi(periode))) params.set(k, String(v));
  return `${OBSERVATORY_API_URL}/keyfigures?${params}`;
};

const useValeurs = (url: string | null) => {
  const { data, error, loading } = useApi<KeyFiguresDataInterface[]>(url);
  const valeurs: Valeurs | undefined = data?.[0] ? valeursIndicateurs(data[0]) : undefined;
  return { valeurs, error, loading };
};

// Balisage DSFR écrit à la main : le composant Tooltip impose le libellé « Information contextuelle »
// à tous les boutons, indistinguables pour un lecteur d'écran (RGAA 11.9).
// Bouton icône plutôt que fr-btn--tooltip : le JS DSFR n'ouvre ce dernier qu'au clic, jamais au survol.
function Definition(props: { label: string; aide: string }) {
  // useId produit des « : », que le JS DSFR ne retrouve pas dans ses sélecteurs.
  const id = `definition-${useId().replace(/:/g, "")}`;
  return (
    <>
      <button
        className={fr.cx("fr-btn", "fr-btn--tertiary-no-outline", "fr-btn--sm", "fr-icon-question-line")}
        type="button"
        aria-describedby={id}
      >
        Définition : {props.label}
      </button>
      <span className={fr.cx("fr-tooltip", "fr-placement")} id={id} role="tooltip" aria-hidden="true">
        {props.aide}
      </span>
    </>
  );
}

function Tuile(props: { id: IndicateurId; valeurs: Valeurs; reference?: Valeurs }) {
  const { id, valeurs, reference } = props;
  const def = indicateurs[id];
  const valeur = valeurs[id];
  const v = reference ? variation(id, valeur, reference[id]) : undefined;
  const valeurRef = reference?.[id];
  const severity =
    v?.significatif && !def.unit ? (v.sens === "hausse" ? "success" : "error") : undefined;
  return (
    <div className={styles.kpi}>
      <span className={styles.kpiHelp}>
        <Definition label={def.label} aide={def.aide} />
      </span>
      <p className={styles.kpiValue}>
        {valeur === undefined ? "—" : formatValeur(valeur, def.format)}
        {def.unit && valeur !== undefined && <span className={styles.kpiUnit}> {def.unit}</span>}
      </p>
      <p className={styles.kpiLabel}>
        {def.label}
      </p>
      {v && (
        <p className={fr.cx("fr-text--sm", "fr-mb-0")}>
          <Badge as="span" small noIcon severity={severity}>
            {v.sens === "stable" ? (
              <>
                <span aria-hidden="true">{v.texte}</span>
                <span className={fr.cx("fr-sr-only")}>stable</span>
              </>
            ) : (
              v.texte
            )}
          </Badge>
          {valeurRef !== undefined && (
            <span className={styles.kpiRef}>
              {" "}
              contre {formatValeur(valeurRef, def.format)}
              {def.unit && ` ${def.unit}`}
            </span>
          )}
        </p>
      )}
    </div>
  );
}

export interface GroupeIndicateurs {
  titre?: string;
  ids: IndicateurId[];
}

export default function ChiffresCles(props: {
  code: string;
  type: PerimeterType;
  periode: string;
  comparaison: Comparaison | undefined;
  groupes: GroupeIndicateurs[];
}) {
  const refPeriode = props.comparaison && periodeReference(props.periode, props.comparaison);
  const courant = useValeurs(keyfiguresUrl(props.code, props.type, props.periode));
  const reference = useValeurs(keyfiguresUrl(props.code, props.type, refPeriode));

  if (courant.loading) {
    return <p className={fr.cx("fr-text--sm")}>Chargement des indicateurs…</p>;
  }
  if (courant.error) {
    return (
      <div className={fr.cx("fr-callout")}>
        <p className={fr.cx("fr-callout__text")}>Indicateurs indisponibles : {courant.error}</p>
      </div>
    );
  }
  if (!courant.valeurs) {
    return (
      <div className={fr.cx("fr-callout")}>
        <p className={fr.cx("fr-callout__text")}>Pas de données pour : {periodeLabel(props.periode).toLowerCase()}.</p>
      </div>
    );
  }
  return (
    <>
      {props.groupes.map((g, i) => (
        <section key={g.titre ?? i} aria-label={g.titre}>
          {g.titre && <h3 className={fr.cx("fr-text--bold", "fr-text--md", "fr-mb-1w", "fr-mt-3w")}>{g.titre}</h3>}
          <div className={styles.kpis}>
            {g.ids.map((id) => (
              <Tuile
                key={id}
                id={id}
                valeurs={courant.valeurs!}
                reference={reference.valeurs}
              />
            ))}
          </div>
        </section>
      ))}
    </>
  );
}
