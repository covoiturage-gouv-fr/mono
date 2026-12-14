import { OBSERVATORY_API_URL } from "@/helpers/api";
import {
  behaviourIndicatorValues,
  variation,
  formatIndicatorValue,
  IndicatorId,
  indicators,
  IndicatorValues,
  indicatorValues,
} from "@/helpers/indicators";
import { per100CarWorkers } from "@/helpers/mobpro";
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

/** Ajoute les indicateurs pour 1 000 habitants. */
export const withPopulation = (values: IndicatorValues, pop: number | null): IndicatorValues => ({
  ...values,
  passagersHab: perThousand(values.passagers, pop),
  actifsHab: perThousand(values.actifs, pop),
});

/** Ajoute les indicateurs rapportés aux actifs en voiture ; `months` : mois de la période. */
export const withMobpro = (values: IndicatorValues, mobpro: CompareEntry["mobpro"], months: number): IndicatorValues => {
  if (!mobpro) return values;
  // Effectifs pondérés : l'API les renvoie en chaîne.
  const carWorkers = Number(mobpro.car_workers);
  return {
    ...values,
    passagersActifsVoiture: per100CarWorkers(values.passagers, carWorkers, months),
    actifsActifsVoiture: per100CarWorkers(values.actifs, carWorkers, 1),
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
    e.mobpro,
    months,
  );

/** Source dont dépend la valeur du territoire (les indicateurs par habitant reprennent un volume). */
const DERIVED_FROM: Partial<Record<IndicatorId, "keyfigures" | "behaviour">> = {
  passagersHab: "keyfigures",
  actifsHab: "behaviour",
  passagersActifsVoiture: "keyfigures",
  actifsActifsVoiture: "behaviour",
  // Le recensement ne dépend pas de la période : les chiffres clés sont toujours là.
  partVoiture: "keyfigures",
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

export const PROFILE: IndicatorId[] = [
  "passagersHab",
  "actifsHab",
  "personnesVehicule",
  "partReguliers",
  "retention3m",
  "partIncites",
  "distance",
  "duree",
  "passagersActifsVoiture",
  "actifsActifsVoiture",
  "partVoiture",
];

const formatWithUnit = (id: IndicatorId, v: number | undefined) => {
  if (v === undefined || Number.isNaN(v)) return "—";
  const def = indicators[id];
  return `${formatIndicatorValue(v, def.format)}${def.unit ? ` ${def.unit}` : ""}`;
};

/**
 * Tableau du profil comparé : territoire, maille supérieure, France, et l'écart avec la référence
 * la plus proche de chaque indicateur (la France pour la distance et la durée).
 */
export const profileTable = (entries: CompareEntry[], months = 1) => {
  const [own, ...refs] = entries;
  if (!own) return undefined;
  const upper = refs.find((e) => e.type !== "country");
  const france = refs.find((e) => e.type === "country");
  const columns = [upper, france].filter((e): e is CompareEntry => e !== undefined);
  const rows = PROFILE.flatMap((id) => {
    const value = entryValues(own, months)[id];
    if (value === undefined || Number.isNaN(value)) return [];
    const compared = references(id, entries, months);
    const valueOf = (e: CompareEntry) => compared.find((r) => r.entry === e)?.value;
    const gap = compared[0] && variation(id, value, compared[0].value);
    return [[indicators[id].label, formatWithUnit(id, value), ...columns.map((e) => formatWithUnit(id, valueOf(e))), gap?.text ?? "—"]];
  });
  return { headers: ["Indicateur", ...[own, ...columns].map(entryName), "Écart"], rows };
};
