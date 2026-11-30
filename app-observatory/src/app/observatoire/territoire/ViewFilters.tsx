"use client";
import {
  Comparaison,
  comparaisonOptions,
  FiltreId,
  Filtres,
  filtresParVue,
  filtresValeurs,
  maillesPour,
  parsePeriode,
  PeriodeKind,
  periodeKinds,
  periodeOptions,
  TerritoireUrlState,
  vuesAvecPeriodes,
} from "@/helpers/territoireUrl";
import { fr } from "@codegouvfr/react-dsfr";
import { SegmentedControl, SegmentedControlProps } from "@codegouvfr/react-dsfr/SegmentedControl";
import Select from "@codegouvfr/react-dsfr/Select";
import { useMemo } from "react";
import { filtresLabels } from "./views";
import styles from "./Dashboard.module.scss";


const kindLabels: Record<PeriodeKind, string> = {
  mois: "Mois",
  trimestre: "Trimestre",
  semestre: "Semestre",
  annee: "Année",
};




export default function ViewFilters(props: {
  state: TerritoireUrlState;
  /** Période affichée : un mois, ou trimestre / semestre / année pour la vue Chiffres par période. */
  periode: string;
  comparaison: Comparaison | undefined;
  /** La vue affiche des variations : la liste « Comparer à » a un sens. */
  comparer: boolean;
  dernierMois: string;
  onChange: (change: Partial<TerritoireUrlState>) => void;
}) {
  const { state, periode, comparaison, dernierMois, onChange } = props;
  const kind = parsePeriode(periode)!.kind;
  const options = useMemo(
    () => periodeOptions(kind, dernierMois),
    [kind, dernierMois],
  );

  const choisirKind = (k: PeriodeKind) =>
    onChange({ periode: k === "mois" ? undefined : periodeOptions(k, dernierMois)[0].value });

  const choisirPeriode = (value: string) =>
    kind === "mois"
      ? onChange({ mois: value === dernierMois ? undefined : value })
      : onChange({ periode: value });

  const comparaisons = useMemo(() => comparaisonOptions(periode), [periode]);

  const filtre = (id: FiltreId) => {
    const { label, options } = filtresLabels[id];
    return (
      <Select
        key={id}
        label={label}
        className={fr.cx("fr-mb-0")}
        nativeSelectProps={{
          value: state.filtres[id],
          // Valeur issue des options proposées ci-dessous.
          onChange: (e) =>
            onChange({ filtres: { ...state.filtres, [id]: e.target.value as Filtres[typeof id] } }),
        }}
      >
        {(id === "maille" ? maillesPour(state.type) : filtresValeurs[id]).map((v) => (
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
        {vuesAvecPeriodes.includes(state.vue) && (
          <SegmentedControl
            legend="Période"
            small
            segments={
              periodeKinds.map(
                (k): SegmentedControlProps.SegmentWithoutIcon => ({
                  label: kindLabels[k],
                  nativeInputProps: { value: k, checked: kind === k, onChange: () => choisirKind(k) },
                }),
              ) as SegmentedControlProps.Segments
            }
          />
        )}
        <Select
          label={kindLabels[kind]}
          className={fr.cx("fr-mb-0")}
          nativeSelectProps={{ value: periode, onChange: (e) => choisirPeriode(e.target.value) }}
        >
          {options.map((o) => (
            <option key={o.value} value={o.value}>
              {o.label}
            </option>
          ))}
        </Select>
        {props.comparer && comparaisons.length > 0 && (
          <Select
            label="Comparer à"
            className={fr.cx("fr-mb-0")}
            nativeSelectProps={{
              value: comparaison,
              onChange: (e) => onChange({ comparaison: e.target.value as Comparaison }),
            }}
          >
            {comparaisons.map((o) => (
              <option key={o.value} value={o.value}>
                {o.label}
              </option>
            ))}
          </Select>
        )}
        {filtresParVue[state.vue].map(filtre)}
      </div>
    </div>
  );
}
