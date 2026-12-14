"use client";
import Frame, { DataTable } from "@/components/observatoire/Frame";
import { CompareEntry, compareUrl, entryValues, positions, references } from "@/helpers/compare";
import { formatIndicatorValue, IndicatorId, indicators } from "@/helpers/indicators";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";
import { useApi } from "@/hooks/useApi";
import { fr } from "@codegouvfr/react-dsfr";
import styles from "./Dashboard.module.scss";

const PROFILE: IndicatorId[] = [
  "passagersHab",
  "actifsHab",
  "personnesVehicule",
  "partReguliers",
  "retention3m",
  "partIncites",
  "distance",
  "duree",
];

const format = (id: IndicatorId, v: number | undefined) => {
  if (v === undefined || Number.isNaN(v)) return "—";
  const def = indicators[id];
  return `${formatIndicatorValue(v, def.format)}${def.unit ? ` ${def.unit}` : ""}`;
};

const name = (e: CompareEntry) => (e.label === "Territoire" ? (e.libelle ?? e.code) : `${e.label} (${e.libelle ?? e.code})`);

/** Le territoire et ses références sur une règle par indicateur ; le tableau en est l'équivalent texte. */
export default function ComparedProfile(props: { code: string; type: PerimeterType; yearMonth: string }) {
  const { data, error, loading } = useApi<CompareEntry[]>(compareUrl(props.code, props.type, props.yearMonth));
  const entries = data ?? [];
  const rows = entries.length
    ? PROFILE.map((id) => {
        const refs = new Map(references(id, entries).map((r) => [r.entry.code + r.entry.type, r.value]));
        const own = entryValues(entries[0])[id];
        const values = entries.map((e, i) => (i === 0 ? own : refs.get(e.code + e.type)));
        return { id, values: values.map((v) => (v === undefined || Number.isNaN(v) ? undefined : v)) };
      }).filter((r) => r.values[0] !== undefined)
    : [];

  const table: DataTable = {
    headers: ["Indicateur", ...entries.map(name)],
    rows: rows.map((r) => [indicators[r.id].label, ...r.values.map((v) => format(r.id, v))]),
  };

  return (
    <Frame
      title="Profil comparé"
      summary="Le territoire (point plein) et ses territoires de référence, du plus petit au plus grand sur chaque ligne."
      state={loading ? "loading" : error ? "error" : rows.length ? undefined : "empty"}
      table={table}
    >
      <ul className={styles.profile} aria-hidden="true">
        {rows.map((r) => {
          const pos = positions(r.values);
          return (
            <li key={r.id} className={styles.profileRow}>
              <span className={fr.cx("fr-text--sm", "fr-mb-0")}>{indicators[r.id].label}</span>
              <span className={fr.cx("fr-text--sm", "fr-text--bold", "fr-mb-0")}>{format(r.id, r.values[0])}</span>
              <span className={styles.profileRule}>
                {pos.map((p, i) =>
                  p === undefined ? null : (
                    <span
                      key={i}
                      className={i === 0 ? styles.profileOwn : styles.profileRef}
                      style={{ left: `${p}%` }}
                      title={`${name(entries[i])} : ${format(r.id, r.values[i])}`}
                    />
                  ),
                )}
              </span>
            </li>
          );
        })}
      </ul>
    </Frame>
  );
}
