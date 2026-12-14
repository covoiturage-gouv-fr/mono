"use client";
import { OBSERVATORY_API_URL } from "@/helpers/api";
import { behaviourUrl, roleRow } from "@/helpers/behaviour";
import { CompareEntry, compareUrl, dataSource, referenceLine, withPopulation } from "@/helpers/compare";
import {
  behaviourIndicatorValues,
  formatIndicatorValue,
  IndicatorId,
  indicators,
  IndicatorValues,
  indicatorValues,
  isMasked,
  rolesBalance,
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

interface Fetched {
  data: unknown[] | undefined;
  error: string | null;
  loading: boolean;
}

/** Valeurs des deux sources fusionnées ; la commune masquée vient de la ligne behaviour du rôle. */
const mergeValues = (kf: Fetched, behaviour: Fetched, role: BehaviourRole, pop: number | null) => {
  const kfRow = kf.data?.[0] as KeyFiguresDataInterface | undefined;
  const rows = behaviour.data as BehaviourDataInterface[] | undefined;
  const row = roleRow(rows, role);
  const values: IndicatorValues | undefined =
    kfRow || row
      ? withPopulation(
          {
            ...(kfRow ? indicatorValues(kfRow) : {}),
            ...(row ? { ...behaviourIndicatorValues(row), equilibre: rolesBalance(rows) } : {}),
          },
          pop,
        )
      : undefined;
  return { values, masked: row ? isMasked(row) : false };
};

const useFigures = (
  code: string,
  type: PerimeterType,
  periodKey: string | undefined,
  needs: Set<"keyfigures" | "behaviour">,
  role: BehaviourRole,
  pop: number | null,
) => {
  const kf = useApi<unknown[]>(needs.has("keyfigures") ? keyfiguresUrl(code, type, periodKey) : null);
  const behaviour = useApi<unknown[]>(needs.has("behaviour") ? behaviourUrl(code, type, periodKey) : null);
  const needed = [needs.has("keyfigures") && kf, needs.has("behaviour") && behaviour].filter(Boolean) as Fetched[];
  return {
    ...mergeValues(kf, behaviour, role, pop),
    loading: needed.some((f) => f.loading),
    // Une source en panne n'efface pas l'autre : ses tuiles affichent « — ».
    error: needed.every((f) => f.error) ? needed.map((f) => f.error).join(" ; ") : null,
  };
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
  /** « EPCI 12 % · France 9 % » : mêmes indicateurs chez les territoires englobants. */
  references?: string;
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
      {props.references && <p className={fr.cx("fr-text--xs", "fr-mb-0", "fr-mt-1v")}>{props.references}</p>}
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
  /** Public des indicateurs behaviour (vue Usagers) ; tous par défaut. */
  role?: BehaviourRole;
  /** Ligne sous les tuiles, sans variation (CO₂ de la vue d'ensemble). */
  note?: (values: IndicatorValues) => React.ReactNode;
}) {
  const role = props.role ?? "any";
  const ids = props.groups.flatMap((g) => g.ids);
  const needs = new Set(ids.map(dataSource));
  const refPeriod = props.comparison && referencePeriod(props.periodKey, props.comparison);
  // Références englobantes : tous rôles seulement, la route n'a pas le détail conducteurs / passagers.
  const compareNeeded = role === "any" && ids.some((id) => indicators[id].compare);
  const compare = useApi<CompareEntry[]>(compareNeeded ? compareUrl(props.code, props.type, props.periodKey) : null);
  const entries = compare.data ?? [];
  const pop = entries[0]?.pop ?? null;
  const currentValue = useFigures(props.code, props.type, props.periodKey, needs, role, pop);
  const reference = useFigures(props.code, props.type, refPeriod, needs, role, pop);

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
                references={referenceLine(id, entries)}
              />
            ))}
          </div>
        </section>
      ))}
      {props.note?.(currentValue.values)}
    </>
  );
}
