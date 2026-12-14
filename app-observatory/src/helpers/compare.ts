import { OBSERVATORY_API_URL } from "@/helpers/api";
import {
  behaviourIndicatorValues,
  formatIndicatorValue,
  IndicatorId,
  indicators,
  IndicatorValues,
  indicatorValues,
} from "@/helpers/indicators";
import { apiPeriod } from "@/helpers/territoryUrl";
import { BehaviourDataInterface, KeyFiguresDataInterface } from "@/interfaces/observatoire/dataInterfaces";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";

/** Une ligne de /compare : le territoire d'abord, puis ses références de la plus proche à la France. */
export interface CompareEntry {
  type: PerimeterType;
  code: string;
  libelle: string | null;
  /** « Territoire », « EPCI », « AOM », « AOM principale », « Région (AOM) », « Département », « Région », « France ». */
  label: string;
  pop: number | null;
  keyfigures: KeyFiguresDataInterface | null;
  /** Mois seulement, tous rôles. */
  behaviour: BehaviourDataInterface | null;
}

/** « Rennes » pour le territoire, « EPCI (Rennes Métropole) » pour une référence. */
export const entryName = (e: CompareEntry) =>
  e.label === "Territoire" ? (e.libelle ?? e.code) : `${e.label} (${e.libelle ?? e.code})`;

export const compareUrl = (code: string, type: PerimeterType, periodKey: string | undefined): string | null => {
  if (!periodKey) return null;
  const params = new URLSearchParams({ code, type });
  for (const [k, v] of Object.entries(apiPeriod(periodKey))) params.set(k, String(v));
  return `${OBSERVATORY_API_URL}/compare?${params}`;
};

const perThousand = (value: number | undefined, pop: number | null) =>
  value === undefined || !pop ? undefined : Math.round((value / pop) * 10_000) / 10;

/** Ajoute les indicateurs pour 1 000 habitants. */
export const withPopulation = (values: IndicatorValues, pop: number | null): IndicatorValues => ({
  ...values,
  passagersHab: perThousand(values.passagers, pop),
  actifsHab: perThousand(values.actifs, pop),
});

export const entryValues = (e: CompareEntry): IndicatorValues =>
  withPopulation(
    {
      ...(e.keyfigures ? indicatorValues(e.keyfigures) : {}),
      ...(e.behaviour ? behaviourIndicatorValues(e.behaviour) : {}),
    },
    e.pop,
  );

/** Source dont dépend la valeur du territoire (les indicateurs par habitant reprennent un volume). */
export const dataSource = (id: IndicatorId): "keyfigures" | "behaviour" =>
  id === "passagersHab" ? "keyfigures" : id === "actifsHab" ? "behaviour" : (indicators[id].source as "keyfigures" | "behaviour");

/** Références d'un indicateur selon sa règle, avec leur valeur. */
export const references = (id: IndicatorId, entries: CompareEntry[]) => {
  const rule = indicators[id].compare;
  if (!rule) return [];
  return entries
    .slice(1)
    .filter((e) => rule === "all" || e.type === "country")
    .map((e) => ({ entry: e, value: entryValues(e)[id] }))
    .filter((r): r is { entry: CompareEntry; value: number } => r.value !== undefined && !Number.isNaN(r.value));
};

/** « EPCI 12 % · France 9 % » sous une tuile ; rien pour un volume brut ou sans référence chiffrée. */
export const referenceLine = (id: IndicatorId, entries: CompareEntry[]): string | undefined => {
  const refs = references(id, entries);
  if (!refs.length) return undefined;
  const def = indicators[id];
  return refs
    .map((r) => `${r.entry.label} ${formatIndicatorValue(r.value, def.format)}${def.unit ? ` ${def.unit}` : ""}`)
    .join(" · ");
};

/** Position (0 à 100) de chaque valeur sur la règle de sa ligne, du minimum au maximum. */
export const positions = (values: (number | undefined)[]): (number | undefined)[] => {
  const known = values.filter((v): v is number => v !== undefined);
  const min = Math.min(...known);
  const max = Math.max(...known);
  return values.map((v) => (v === undefined ? undefined : max === min ? 50 : ((v - min) / (max - min)) * 100));
};
