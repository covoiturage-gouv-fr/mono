"use client";
import { OBSERVATORY_API_URL } from "@/helpers/api";
import { behaviourUrl, roleRow } from "@/helpers/behaviour";
import {
  behaviourIndicatorValues,
  formatIndicatorValue,
  IndicatorId,
  indicators,
  IndicatorValues,
  indicatorValues,
  isMasked,
  tileSeverity,
  variation,
} from "@/helpers/indicators";
import {
  Comparison,
  apiPeriod,
  periodLabel,
  referencePeriod,
} from "@/helpers/territoryUrl";
import { useApi } from "@/hooks/useApi";
import {
  BehaviourDataInterface,
  BehaviourRole,
  KeyFiguresDataInterface,
} from "@/interfaces/observatoire/dataInterfaces";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";
import { fr } from "@codegouvfr/react-dsfr";
import Badge from "@codegouvfr/react-dsfr/Badge";
import { useId } from "react";
import styles from "./Dashboard.module.scss";

const keyfiguresUrl = (code: string, type: PerimeterType, periodKey: string | undefined) => {
  if (!periodKey) return null;
  const params = new URLSearchParams({ code, type, direction: "both" });
  for (const [k, v] of Object.entries(apiPeriod(periodKey))) params.set(k, String(v));
  return `${OBSERVATORY_API_URL}/keyfigures?${params}`;
};

/** keyfigures (toutes périodes) ou behaviour (vue Comportements, mois seulement, un rôle). */
export type FiguresSource = { kind: "keyfigures" } | { kind: "behaviour"; role: BehaviourRole };

const sourceUrl = (source: FiguresSource, code: string, type: PerimeterType, periodKey: string | undefined) =>
  source.kind === "keyfigures" ? keyfiguresUrl(code, type, periodKey) : behaviourUrl(code, type, periodKey);

const toValues = (
  source: FiguresSource,
  data: unknown[] | undefined,
): { values?: IndicatorValues; masked: boolean } => {
  if (source.kind === "keyfigures") {
    const kf = data?.[0] as KeyFiguresDataInterface | undefined;
    return { values: kf ? indicatorValues(kf) : undefined, masked: false };
  }
  const row = roleRow(data as BehaviourDataInterface[] | undefined, source.role);
  return { values: row ? behaviourIndicatorValues(row) : undefined, masked: row ? isMasked(row) : false };
};

const useIndicatorValues = (source: FiguresSource, url: string | null) => {
  const { data, error, loading } = useApi<unknown[]>(url);
  return { ...toValues(source, data), error, loading };
};

export const MASKED_TEXT = "Masqué : moins de 10 covoitureurs actifs sur la commune (secret statistique).";

// Balisage DSFR écrit à la main : le composant Tooltip impose le libellé « Information contextuelle »
// à tous les boutons, indistinguables pour un lecteur d'écran (RGAA 11.9).
// Bouton icône plutôt que fr-btn--tooltip : le JS DSFR n'ouvre ce dernier qu'au clic, jamais au survol.
function Definition(props: { label: string; help: string }) {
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
        {props.help}
      </span>
    </>
  );
}

function KeyFigureTile(props: {
  id: IndicatorId;
  indicatorValuesById: IndicatorValues;
  reference?: IndicatorValues;
  masked: boolean;
}) {
  const { id, indicatorValuesById, reference } = props;
  const def = indicators[id];
  const indicatorValue = indicatorValuesById[id];
  const v = reference ? variation(id, indicatorValue, reference[id]) : undefined;
  const referenceValue = reference?.[id];
  const severity = tileSeverity(id, v);
  return (
    <div className={styles.kpi}>
      <span className={styles.kpiHelp}>
        <Definition label={def.label} help={def.help} />
      </span>
      <p className={styles.kpiValue}>
        {indicatorValue === undefined ? "—" : formatIndicatorValue(indicatorValue, def.format)}
        {def.unit && indicatorValue !== undefined && <span className={styles.kpiUnit}> {def.unit}</span>}
      </p>
      <p className={styles.kpiLabel}>
        {def.label}
      </p>
      {indicatorValue === undefined && props.masked && (
        <p className={fr.cx("fr-text--xs", "fr-mb-0")}>{MASKED_TEXT}</p>
      )}
      {v && (
        <p className={fr.cx("fr-text--sm", "fr-mb-0")}>
          <Badge as="span" small noIcon severity={severity}>
            {v.direction === "stable" ? (
              <>
                <span aria-hidden="true">{v.text}</span>
                <span className={fr.cx("fr-sr-only")}>stable</span>
              </>
            ) : (
              v.text
            )}
          </Badge>
          {referenceValue !== undefined && (
            <span className={styles.kpiRef}>
              {" "}
              contre {formatIndicatorValue(referenceValue, def.format)}
              {def.unit && ` ${def.unit}`}
            </span>
          )}
        </p>
      )}
    </div>
  );
}

export interface IndicatorGroup {
  title?: string;
  ids: IndicatorId[];
}

export default function KeyFigures(props: {
  code: string;
  type: PerimeterType;
  periodKey: string;
  comparison: Comparison | undefined;
  groups: IndicatorGroup[];
  source?: FiguresSource;
}) {
  const source = props.source ?? { kind: "keyfigures" };
  const refPeriod = props.comparison && referencePeriod(props.periodKey, props.comparison);
  const currentValue = useIndicatorValues(source, sourceUrl(source, props.code, props.type, props.periodKey));
  const reference = useIndicatorValues(source, sourceUrl(source, props.code, props.type, refPeriod));

  if (currentValue.loading) {
    return <p className={fr.cx("fr-text--sm")}>Chargement des indicateurs…</p>;
  }
  if (currentValue.error) {
    return (
      <div className={fr.cx("fr-callout")}>
        <p className={fr.cx("fr-callout__text")}>Indicateurs indisponibles : {currentValue.error}</p>
      </div>
    );
  }
  if (!currentValue.values) {
    return (
      <div className={fr.cx("fr-callout")}>
        <p className={fr.cx("fr-callout__text")}>Pas de données pour : {periodLabel(props.periodKey).toLowerCase()}.</p>
      </div>
    );
  }
  return (
    <>
      {reference.error && (
        <p className={fr.cx("fr-text--sm", "fr-mb-0")}>Comparaison indisponible : {reference.error}</p>
      )}
      {props.groups.map((g, i) => (
        <section key={g.title ?? i} aria-label={g.title}>
          {g.title && <h3 className={fr.cx("fr-text--bold", "fr-text--md", "fr-mb-1w", "fr-mt-3w")}>{g.title}</h3>}
          <div className={styles.kpis}>
            {g.ids.map((id) => (
              <KeyFigureTile
                key={id}
                id={id}
                indicatorValuesById={currentValue.values!}
                reference={reference.values}
                masked={currentValue.masked}
              />
            ))}
          </div>
        </section>
      ))}
    </>
  );
}
