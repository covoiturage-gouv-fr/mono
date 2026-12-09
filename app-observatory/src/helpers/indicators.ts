import { BehaviourDataInterface, KeyFiguresDataInterface } from "@/interfaces/observatoire/dataInterfaces";

export type IndicatorId =
  | "passagers"
  | "personnesVehicule"
  | "primoConducteurs"
  | "primoPassagers"
  | "distance"
  | "duree"
  | "interne"
  | "co2"
  | "actifs"
  | "reguliers"
  | "partReguliers"
  | "partTrajetsReguliers"
  | "trajetsMedians"
  | "ancienneteMediane"
  | "retention3m"
  | "primoCovoitureurs"
  | "nouveauxTerritoire";

type Format = "int" | "d1" | "d2";

export interface IndicatorSpec {
  label: string;
  unit?: "%" | "km" | "min" | "mois";
  format: Format;
  /** Écart absolu sous lequel la valeur est « stable » ; absent = écart relatif. */
  threshold?: number;
  /** Ni la hausse ni la baisse ne sont un progrès : variation jamais colorée. */
  neutral?: true;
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
  primoConducteurs: {
    label: "Primo-conducteurs",
    format: "int",
    help: "Conducteurs ayant fait leur tout premier trajet covoituré, tous territoires confondus, sur un trajet qui touche le territoire.",
  },
  primoPassagers: {
    label: "Primo-passagers",
    format: "int",
    help: "Passagers ayant fait leur tout premier trajet covoituré, tous territoires confondus, sur un trajet qui touche le territoire.",
  },
  distance: {
    label: "Distance moyenne",
    unit: "km",
    format: "int",
    neutral: true,
    help: "Distance moyenne parcourue par passager transporté.",
  },
  duree: {
    label: "Durée moyenne",
    unit: "min",
    format: "int",
    neutral: true,
    help: "Durée moyenne d’un trajet par passager transporté.",
  },
  interne: {
    label: "Trajets internes au territoire",
    unit: "%",
    format: "d1",
    neutral: true,
    help: "Part des trajets dont l’origine et la destination sont dans le territoire.",
  },
  co2: {
    label: "Tonnes de CO₂ économisées",
    format: "int",
    help: "Estimation à 195 g de CO₂ par kilomètre-passager.",
  },
  actifs: {
    label: "Covoitureurs actifs",
    format: "int",
    help: "Personnes ayant fait au moins un trajet covoituré sur le territoire dans le mois.",
  },
  reguliers: {
    label: "Covoitureurs réguliers",
    format: "int",
    help: "Covoitureurs actifs au moins 4 jours différents dans le mois sur le territoire.",
  },
  partReguliers: {
    label: "Part de réguliers",
    unit: "%",
    format: "d1",
    help: "Part des covoitureurs actifs qui sont réguliers (au moins 4 jours actifs dans le mois).",
  },
  partTrajetsReguliers: {
    label: "Trajets faits par les réguliers",
    unit: "%",
    format: "d1",
    help: "Part des trajets du territoire faits par les covoitureurs réguliers.",
  },
  trajetsMedians: {
    label: "Trajets par covoitureur (médiane)",
    format: "int",
    threshold: 1,
    // Médiane entière, souvent 2 ou 3 : un trajet d'écart n'est pas un signal.
    neutral: true,
    help: "La moitié des covoitureurs actifs a fait moins de trajets que ce nombre dans le mois, l’autre moitié plus.",
  },
  ancienneteMediane: {
    label: "Ancienneté médiane",
    unit: "mois",
    format: "int",
    neutral: true,
    help: "Mois écoulés depuis le premier mois de covoiturage sur le territoire, médiane des covoitureurs actifs.",
  },
  retention3m: {
    label: "Rétention à 3 mois",
    unit: "%",
    format: "d1",
    help: "Part des covoitureurs arrivés sur le territoire 3 mois plus tôt qui y ont encore fait au moins un trajet ce mois-ci.",
  },
  primoCovoitureurs: {
    label: "Primo-covoitureurs",
    format: "int",
    help: "Personnes ayant fait leur tout premier trajet covoituré, tous territoires confondus, sur un trajet qui touche le territoire. Une personne primo-conductrice et primo-passagère compte une fois.",
  },
  nouveauxTerritoire: {
    label: "Nouveaux sur le territoire",
    format: "int",
    help: "Personnes dont c’est le premier mois de covoiturage sur le territoire, y compris celles qui covoituraient déjà ailleurs. Mesure l’attractivité du territoire ; à ne pas confondre avec les primo-covoitureurs.",
  },
};

export type IndicatorValues = Partial<Record<IndicatorId, number>>;

export const indicatorValues = (kf: KeyFiguresDataInterface): IndicatorValues => {
  // L'API renvoie certaines valeurs en chaîne.
  const n = (v: unknown) => Number(v);
  const passengers = n(kf.passengers);
  const journeys = n(kf.journeys);
  return {
    passagers: passengers,
    personnesVehicule: n(kf.occupation_rate),
    // new_users absent (API antérieure) : la somme compte deux fois un primo conducteur et passager.
    primoCovoitureurs: kf.new_users == null ? n(kf.new_drivers) + n(kf.new_passengers) : n(kf.new_users),
    primoConducteurs: n(kf.new_drivers),
    primoPassagers: n(kf.new_passengers),
    distance: passengers ? Math.round(n(kf.distance) / passengers) : undefined,
    duree: passengers ? Math.round(n(kf.duration) / passengers) : undefined,
    interne: journeys ? Math.round((n(kf.intra_journeys) / journeys) * 1000) / 10 : undefined,
    co2: Math.round(n(kf.distance) * 0.000195),
  };
};

const orUndefined = (v: number | string | null | undefined) => (v == null ? undefined : Number(v));

const percent = (part: number | undefined, total: number) =>
  part === undefined || !total ? undefined : Math.round((part / total) * 1000) / 10;

/** Commune sous 10 actifs pour un des rôles : l'API ne garde qu'actifs, primo et trajets. */
export const isMasked = (b: BehaviourDataInterface) => b.regular_users == null;

// null = masqué par le secret statistique (commune sous 10 actifs) : la tuile affiche « — ».
export const behaviourIndicatorValues = (b: BehaviourDataInterface): IndicatorValues => {
  const n = (v: unknown) => Number(v);
  const retention = orUndefined(b.retention_3m);
  return {
    actifs: n(b.active_users),
    reguliers: orUndefined(b.regular_users),
    partReguliers: percent(orUndefined(b.regular_users), n(b.active_users)),
    partTrajetsReguliers: percent(orUndefined(b.regular_carpools), n(b.carpools)),
    trajetsMedians: orUndefined(b.carpools_median),
    ancienneteMediane: orUndefined(b.seniority_median_months),
    retention3m: retention === undefined ? undefined : Math.round(retention * 1000) / 10,
    primoCovoitureurs: n(b.new_users),
    nouveauxTerritoire: orUndefined(b.new_territory_users),
  };
};

export const tileSeverity = (id: IndicatorId, v: Variation | undefined): "success" | "error" | undefined =>
  v?.significant && !indicators[id].neutral ? (v.direction === "up" ? "success" : "error") : undefined;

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

