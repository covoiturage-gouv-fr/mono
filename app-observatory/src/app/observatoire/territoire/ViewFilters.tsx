"use client";
import {
  Comparison,
  comparisonOptions,
  FilterId,
  Filters,
  filtersByView,
  filterValues,
  meshLevelsFor,
  parsePeriod,
  PeriodKind,
  periodKinds,
  periodOptions,
  TerritoryUrlState,
  viewsWithPeriods,
} from "@/helpers/territoryUrl";
import { fr } from "@codegouvfr/react-dsfr";
import { SegmentedControl, SegmentedControlProps } from "@codegouvfr/react-dsfr/SegmentedControl";
import Select from "@codegouvfr/react-dsfr/Select";
import { useMemo } from "react";
import { filterLabels } from "./views";
import styles from "./Dashboard.module.scss";


const kindLabels: Record<PeriodKind, string> = {
  mois: "Mois",
  trimestre: "Trimestre",
  semestre: "Semestre",
  annee: "Année",
};




export default function ViewFilters(props: {
  state: TerritoryUrlState;
  /** Période affichée : un mois, ou trimestre / semestre / année pour la vue Chiffres par période. */
  periodKey: string;
  comparison: Comparison | undefined;
  /** La vue affiche des variations : la liste « Comparer à » a un sens. */
  compareWith: boolean;
  lastMonth: string;
  onChange: (change: Partial<TerritoryUrlState>) => void;
}) {
  const { state, periodKey, comparison, lastMonth, onChange } = props;
  const kind = parsePeriod(periodKey)!.kind;
  const options = useMemo(
    () => periodOptions(kind, lastMonth),
    [kind, lastMonth],
  );

  const chooseKind = (k: PeriodKind) =>
    onChange({ periodKey: k === "mois" ? undefined : periodOptions(k, lastMonth)[0].value });

  const choosePeriod = (value: string) =>
    kind === "mois"
      ? onChange({ yearMonth: value === lastMonth ? undefined : value })
      : onChange({ periodKey: value });

  const comparisons = useMemo(() => comparisonOptions(periodKey), [periodKey]);

  const filter = (id: FilterId) => {
    const { label, options } = filterLabels[id];
    return (
      <Select
        key={id}
        label={label}
        className={fr.cx("fr-mb-0")}
        nativeSelectProps={{
          value: state.filters[id],
          // Valeur issue des options proposées ci-dessous.
          onChange: (e) =>
            onChange({ filters: { ...state.filters, [id]: e.target.value as Filters[typeof id] } }),
        }}
      >
        {(id === "maille" ? meshLevelsFor(state.type) : filterValues[id]).map((v) => (
          <option key={v} value={v}>
            {(options as Record<string, string>)[v]}
          </option>
        ))}
      </Select>
    );
  };

  return (
    <div className={styles.filters}>
      <div className={styles.filtersRow} role="group" aria-label="Filtres de la vue">
        {viewsWithPeriods.includes(state.view) && (
          <SegmentedControl
            legend="Période"
            small
            segments={
              periodKinds.map(
                (k): SegmentedControlProps.SegmentWithoutIcon => ({
                  label: kindLabels[k],
                  nativeInputProps: { value: k, checked: kind === k, onChange: () => chooseKind(k) },
                }),
              ) as SegmentedControlProps.Segments
            }
          />
        )}
        <Select
          label={kindLabels[kind]}
          className={fr.cx("fr-mb-0")}
          nativeSelectProps={{ value: periodKey, onChange: (e) => choosePeriod(e.target.value) }}
        >
          {options.map((o) => (
            <option key={o.value} value={o.value}>
              {o.label}
            </option>
          ))}
        </Select>
        {props.compareWith && comparisons.length > 0 && (
          <Select
            label="Comparer à"
            className={fr.cx("fr-mb-0")}
            nativeSelectProps={{
              value: comparison,
              onChange: (e) => onChange({ comparison: e.target.value as Comparison }),
            }}
          >
            {comparisons.map((o) => (
              <option key={o.value} value={o.value}>
                {o.label}
              </option>
            ))}
          </Select>
        )}
        {/* La maille se choisit dans le bloc des liaisons, seul à la suivre. */}
        {filtersByView[state.view].filter((id) => id !== "maille").map(filter)}
      </div>
    </div>
  );
}
