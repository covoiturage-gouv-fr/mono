import { BehaviourDataInterface, KeyFiguresDataInterface } from "@/interfaces/observatoire/dataInterfaces";

export type IndicatorId =
  | "passagers"
  | "personnesVehicule"
  | "distance"
  | "duree"
  | "interne"
  | "co2"
  | "partIncites"
  | "actifs"
  | "partReguliers"
  | "retention3m"
  | "primoCovoitureurs"
  | "nouveauxTerritoire"
  | "equilibre"
  | "passagersHab"
  | "actifsHab"
  | "passagersActifsVoiture"
  | "actifsActifsVoiture"
  | "partVoiture";

type Format = "int" | "d1" | "d2";

/** keyfigures : toutes périodes ; behaviour : mois seulement, par rôle ; compare : rapporté à la population. */
export type IndicatorSource = "keyfigures" | "behaviour" | "compare";

export interface IndicatorSpec {
  label: string;
  source: IndicatorSource;
  unit?: "%" | "km" | "min";
  format: Format;
  /** Écart absolu sous lequel la valeur est « stable » ; absent = écart relatif. */
  threshold?: number;
  /** Ni la hausse ni la baisse ne sont un progrès : variation jamais colorée. */
  neutral?: true;
  /** Références comparées (route compare) : toutes, la France seule ; absent = jamais (volume brut). */
  compare?: "all" | "country";
  help: string;
}

export const indicators: Record<IndicatorId, IndicatorSpec> = {
  passagers: {
    source: "keyfigures",
    label: "Passagers transportés",
    format: "int",
    help: "Trajets passagers covoiturés déclarés par une plateforme. Un aller-retour compte pour 2.",
  },
  personnesVehicule: {
    source: "keyfigures",
    label: "Personnes par véhicule",
    format: "d2",
    threshold: 0.05,
    compare: "all",
    help: "Nombre moyen d’occupants d’une voiture covoiturée, conducteur compris.",
  },
  distance: {
    source: "keyfigures",
    label: "Distance moyenne",
    unit: "km",
    format: "int",
    neutral: true,
    compare: "country",
    help: "Distance moyenne parcourue par passager transporté.",
  },
  duree: {
    source: "keyfigures",
    label: "Durée moyenne",
    unit: "min",
    format: "int",
    neutral: true,
    compare: "country",
    help: "Durée moyenne d’un trajet par passager transporté.",
  },
  interne: {
    source: "keyfigures",
    label: "Trajets internes au territoire",
    unit: "%",
    format: "d1",
    neutral: true,
    help: "Part des trajets dont l’origine et la destination sont dans le territoire.",
  },
  co2: {
    source: "keyfigures",
    label: "Tonnes de CO₂ économisées",
    format: "int",
    help: "Estimation à 195 g de CO₂ par kilomètre-passager.",
  },
  partIncites: {
    source: "keyfigures",
    label: "Trajets incités",
    unit: "%",
    format: "d1",
    neutral: true,
    compare: "all",
    help: "Part des trajets qui ont reçu une incitation financière, quel que soit le financeur.",
  },
  actifs: {
    source: "behaviour",
    label: "Covoitureurs actifs",
    format: "int",
    help: "Personnes ayant fait au moins un trajet covoituré sur le territoire dans le mois.",
  },
  partReguliers: {
    source: "behaviour",
    label: "Part de réguliers",
    unit: "%",
    format: "d1",
    compare: "all",
    help: "Part des covoitureurs actifs qui sont réguliers (au moins 4 jours actifs dans le mois).",
  },
  retention3m: {
    source: "behaviour",
    label: "Rétention à 3 mois",
    unit: "%",
    format: "d1",
    compare: "all",
    help: "Part des covoitureurs arrivés sur le territoire 3 mois plus tôt qui y ont encore fait au moins un trajet ce mois-ci.",
  },
  primoCovoitureurs: {
    source: "behaviour",
    label: "Primo-covoitureurs",
    format: "int",
    help: "Personnes ayant fait leur tout premier trajet covoituré, tous territoires confondus, sur un trajet qui touche le territoire. Une personne primo-conductrice et primo-passagère compte une fois.",
  },
  nouveauxTerritoire: {
    source: "behaviour",
    label: "Nouveaux sur le territoire",
    format: "int",
    help: "Personnes dont c’est le premier mois de covoiturage sur le territoire, y compris celles qui covoituraient déjà ailleurs. Mesure l’attractivité du territoire ; à ne pas confondre avec les primo-covoitureurs.",
  },
  equilibre: {
    source: "behaviour",
    label: "Passagers par conducteur",
    format: "d2",
    threshold: 0.05,
    neutral: true,
    compare: "all",
    help: "Passagers actifs du mois pour un conducteur actif. Au-dessus de 1, l’offre de places manque ; en dessous, ce sont les passagers.",
  },
  passagersHab: {
    source: "compare",
    label: "Passagers pour 1 000 habitants",
    format: "d1",
    compare: "all",
    help: "Passagers transportés sur la période pour 1 000 habitants du territoire (population municipale du dernier millésime).",
  },
  actifsHab: {
    source: "compare",
    label: "Covoitureurs actifs pour 1 000 habitants",
    format: "d1",
    compare: "all",
    help: "Covoitureurs actifs du mois pour 1 000 habitants du territoire (population municipale du dernier millésime).",
  },
  passagersActifsVoiture: {
    source: "compare",
    label: "Passagers par mois pour 100 actifs en voiture",
    format: "d1",
    compare: "all",
    help: "Passagers transportés par mois pour 100 actifs résidents allant travailler en voiture (INSEE, recensement 2023). Le recensement compte des personnes, le registre des trajets : à comparer, ce n’est pas une part de marché.",
  },
  actifsActifsVoiture: {
    source: "compare",
    label: "Covoitureurs actifs pour 100 actifs en voiture",
    format: "d1",
    compare: "all",
    help: "Covoitureurs actifs du mois pour 100 actifs résidents allant travailler en voiture (INSEE, recensement 2023).",
  },
  partVoiture: {
    source: "compare",
    label: "Actifs allant travailler en voiture",
    unit: "%",
    format: "d1",
    compare: "all",
    help: "Part des actifs résidents qui vont travailler en voiture (INSEE, recensement 2023) : contexte du territoire.",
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
    distance: passengers ? Math.round(n(kf.distance) / passengers) : undefined,
    duree: passengers ? Math.round(n(kf.duration) / passengers) : undefined,
    interne: journeys ? Math.round((n(kf.intra_journeys) / journeys) * 1000) / 10 : undefined,
    co2: Math.round(n(kf.distance) * 0.000195),
    partIncites: journeys && kf.has_incentive != null ? Math.round((n(kf.has_incentive) / journeys) * 1000) / 10 : undefined,
  };
};

const orUndefined = (v: number | string | null | undefined) => (v == null ? undefined : Number(v));

const percent = (part: number | undefined, total: number) =>
  part === undefined || !total ? undefined : Math.round((part / total) * 1000) / 10;

/** Passagers actifs par conducteur actif ; absent sans conducteur. Les actifs restent publiés sous le secret statistique. */
export const rolesBalance = (rows: BehaviourDataInterface[] | undefined): number | undefined => {
  const active = (role: string) => Number(rows?.find((r) => r.role === role)?.active_users ?? 0);
  return active("driver") ? Math.round((active("passenger") / active("driver")) * 100) / 100 : undefined;
};

/** Commune sous 10 actifs pour un des rôles : l'API ne garde qu'actifs, primo et trajets. */
export const isMasked = (b: BehaviourDataInterface) => b.regular_users == null;

// null = masqué par le secret statistique (commune sous 10 actifs) : la tuile affiche « — ».
export const behaviourIndicatorValues = (b: BehaviourDataInterface): IndicatorValues => {
  const n = (v: unknown) => Number(v);
  const retention = orUndefined(b.retention_3m);
  return {
    actifs: n(b.active_users),
    partReguliers: percent(orUndefined(b.regular_users), n(b.active_users)),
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

