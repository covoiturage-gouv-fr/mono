import { OBSERVATORY_API_URL } from "@/helpers/api";
import {
  behaviourIndicatorValues,
  formatIndicatorValue,
  IndicatorId,
  indicators,
  IndicatorValues,
  indicatorValues,
} from "@/helpers/indicators";
import { carpoolerTrips, commutersPer1000CarWorkers } from "@/helpers/mobpro";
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
  /** Actifs résidents du recensement INSEE ; null si le territoire manque au recensement. */
  mobpro: { workers: number; car_workers: number; car_share: number } | null;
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

const withPopulation = (values: IndicatorValues, pop: number | null): IndicatorValues => ({
  ...values,
  passagersHab: perThousand(values.passagers, pop),
});

/** `months` : mois de la période ; les trajets viennent des chiffres clés de la ligne /compare. */
const withMobpro = (values: IndicatorValues, entry: CompareEntry | undefined, months: number): IndicatorValues => {
  const mobpro = entry?.mobpro;
  if (!mobpro) return values;
  // Effectifs pondérés : l'API les renvoie en chaîne.
  const carWorkers = Number(mobpro.car_workers);
  const kf = entry.keyfigures;
  return {
    ...values,
    navetteurs: commutersPer1000CarWorkers(carpoolerTrips(kf?.passengers, kf?.trips), carWorkers, months),
    partVoiture: mobpro.car_share === null ? undefined : Number(mobpro.car_share),
  };
};

export const entryValues = (e: CompareEntry, months = 1): IndicatorValues =>
  withMobpro(
    withPopulation(
      {
        ...(e.keyfigures ? indicatorValues(e.keyfigures) : {}),
        ...(e.behaviour ? behaviourIndicatorValues(e.behaviour) : {}),
      },
      e.pop,
    ),
    e,
    months,
  );

/** Valeurs du territoire complétées par sa population et ses actifs, tirés de sa ligne /compare. */
export const territoryValues = (values: IndicatorValues, entries: CompareEntry[], months: number): IndicatorValues =>
  withMobpro(withPopulation(values, entries[0]?.pop ?? null), entries[0], months);

/** Définition d'une tuile ; la part des actifs en voiture situe les navetteurs. */
export const tileHelp = (id: IndicatorId, values: IndicatorValues): string => {
  const help = indicators[id].help;
  if (id !== "navetteurs" || values.partVoiture === undefined) return help;
  return `${help} Sur ce territoire, ${formatIndicatorValue(values.partVoiture, "d1")} % des actifs résidents vont travailler en voiture.`;
};

/** Source dont dépend la valeur du territoire (les indicateurs par habitant reprennent un volume). */
const DERIVED_FROM: Partial<Record<IndicatorId, "keyfigures" | "behaviour">> = {
  passagersHab: "keyfigures",
  navetteurs: "keyfigures",
};

export const dataSource = (id: IndicatorId): "keyfigures" | "behaviour" =>
  DERIVED_FROM[id] ?? (indicators[id].source as "keyfigures" | "behaviour");

/** Références d'un indicateur selon sa règle, avec leur valeur. */
export const references = (id: IndicatorId, entries: CompareEntry[], months = 1) => {
  const rule = indicators[id].compare;
  if (!rule) return [];
  return entries
    .slice(1)
    .filter((e) => rule === "all" || e.type === "country")
    .map((e) => ({ entry: e, value: entryValues(e, months)[id] }))
    .filter((r): r is { entry: CompareEntry; value: number } => r.value !== undefined && !Number.isNaN(r.value));
};

/** « EPCI 12 % » sous une tuile : la maille supérieure seule ; rien pour un volume brut ou sans référence chiffrée. */
export const referenceLine = (id: IndicatorId, entries: CompareEntry[]): string | undefined => {
  const [ref] = references(id, entries);
  if (!ref) return undefined;
  const def = indicators[id];
  return `${ref.entry.label} ${formatIndicatorValue(ref.value, def.format)}${def.unit ? ` ${def.unit}` : ""}`;
};
