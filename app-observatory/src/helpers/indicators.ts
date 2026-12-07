import { KeyFiguresDataInterface } from "@/interfaces/observatoire/dataInterfaces";

export type IndicatorId =
  | "passagers"
  | "personnesVehicule"
  | "nouveaux"
  | "primoConducteurs"
  | "primoPassagers"
  | "distance"
  | "duree"
  | "interne"
  | "co2";

type Format = "int" | "d1" | "d2";

export interface IndicatorSpec {
  label: string;
  unit?: "%" | "km" | "min";
  format: Format;
  /** Écart absolu sous lequel la valeur est « stable » ; absent = écart relatif. */
  threshold?: number;
  help: string;
}

export const indicators: Record<IndicatorId, IndicatorSpec> = {
  passagers: {
    label: "Passagers transportés",
    format: "int",
    help: "Trajets passagers covoiturés déclarés par une plateforme. Un aller-retour compte pour 2.",
  },
  personnesVehicule: {
    label: "Personnes par véhicule",
    format: "d2",
    threshold: 0.05,
    help: "Nombre moyen d’occupants d’une voiture covoiturée, conducteur compris.",
  },
  nouveaux: {
    label: "Nouveaux covoitureurs",
    format: "int",
    help: "Primo-conducteurs et primo-passagers : premier trajet covoituré sur le territoire ce mois-ci.",
  },
  primoConducteurs: {
    label: "Primo-conducteurs",
    format: "int",
    help: "Conducteurs ayant fait leur premier trajet covoituré sur le territoire ce mois-ci.",
  },
  primoPassagers: {
    label: "Primo-passagers",
    format: "int",
    help: "Passagers ayant fait leur premier trajet covoituré sur le territoire ce mois-ci.",
  },
  distance: {
    label: "Distance moyenne",
    unit: "km",
    format: "int",
    help: "Distance moyenne parcourue par passager transporté.",
  },
  duree: {
    label: "Durée moyenne",
    unit: "min",
    format: "int",
    help: "Durée moyenne d’un trajet par passager transporté.",
  },
  interne: {
    label: "Trajets internes au territoire",
    unit: "%",
    format: "d1",
    help: "Part des trajets dont l’origine et la destination sont dans le territoire.",
  },
  co2: {
    label: "Tonnes de CO₂ économisées",
    format: "int",
    help: "Estimation à 195 g de CO₂ par kilomètre-passager.",
  },
};

export type IndicatorValues = Record<IndicatorId, number | undefined>;

export const indicatorValues = (kf: KeyFiguresDataInterface): IndicatorValues => {
  // L'API renvoie certaines valeurs en chaîne.
  const n = (v: unknown) => Number(v);
  const passengers = n(kf.passengers);
  const journeys = n(kf.journeys);
  return {
    passagers: passengers,
    personnesVehicule: n(kf.occupation_rate),
    nouveaux: n(kf.new_drivers) + n(kf.new_passengers),
    primoConducteurs: n(kf.new_drivers),
    primoPassagers: n(kf.new_passengers),
    distance: passengers ? Math.round(n(kf.distance) / passengers) : undefined,
    duree: passengers ? Math.round(n(kf.duration) / passengers) : undefined,
    interne: journeys ? Math.round((n(kf.intra_journeys) / journeys) * 1000) / 10 : undefined,
    co2: Math.round(n(kf.distance) * 0.000195),
  };
};

const digits: Record<Format, number> = { int: 0, d1: 1, d2: 2 };

export const formatIndicatorValue = (v: number, format: Format): string =>
  v.toLocaleString("fr-FR", { maximumFractionDigits: digits[format] });

export interface Variation {
  text: string;
  direction: "up" | "down" | "stable";
  /** Assez forte pour être colorée. */
  significant: boolean;
}

const pts = (d: number) => {
  const x = Math.abs(d);
  return formatIndicatorValue(x, Math.abs(x - Math.round(x)) < 0.05 ? "int" : "d1") + (x >= 2 ? " pts" : " pt");
};

const sign = (d: number, text: string) => `${d > 0 ? "+" : "−"}${text}`;

// Règles reprises du prototype (GEN-846).
export const variation = (
  id: IndicatorId,
  cur: number | undefined,
  ref: number | undefined,
): Variation | undefined => {
  if (cur === undefined || ref === undefined || ref === 0) return undefined;
  const { unit, threshold, format } = indicators[id];
  const d = cur - ref;
  const toVariation = (stable: boolean, text: string, significant: boolean): Variation =>
    stable
      ? { text: "=", direction: "stable", significant: false }
      : { text, direction: d > 0 ? "up" : "down", significant };
  if (unit === "%") {
    return toVariation(Math.abs(d) < 0.5, sign(d, pts(d)), Math.abs(d) >= 2);
  }
  if (threshold !== undefined) {
    return toVariation(Math.abs(d) < threshold, sign(d, formatIndicatorValue(Math.abs(d), format)), true);
  }
  if (unit) {
    return toVariation(Math.abs(d) < 0.05, sign(d, `${formatIndicatorValue(Math.abs(d), format)} ${unit}`), Math.abs(d / ref) >= 0.05);
  }
  const r = (d / ref) * 100;
  if (r >= 100) return toVariation(false, `×${formatIndicatorValue(cur / ref, "d1")}`, true);
  return toVariation(Math.abs(r) < 2, sign(d, `${formatIndicatorValue(Math.abs(r), "int")} %`), Math.abs(r) >= 5);
};

