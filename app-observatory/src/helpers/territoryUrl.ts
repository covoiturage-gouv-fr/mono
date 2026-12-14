import { INSEECode, PerimeterType, perimeterTypes } from "@/interfaces/observatoire/Perimeter";
import { monthList } from "./lists";

export const viewIds = [
  "mois",
  "chiffres",
  "flux",
  "territoires",
  "comportements",
  "incitations",
  "donnees",
] as const;
export type ViewId = (typeof viewIds)[number];

/** Période précédente, ou même période n ans avant. */
export type Comparison = "precedente" | "1an" | `${number}ans`;

const COMPARISON_PATTERN = /^(?:precedente|1an|(?:[2-9]|[1-9]\d)ans)$/;

const parseComparison = (value: string | null): Comparison | undefined =>
  value !== null && COMPARISON_PATTERN.test(value) ? (value as Comparison) : undefined;

const yearsBefore = (c: Comparison): number => (c === "precedente" ? 0 : parseInt(c, 10));

/** Filtres propres à certaines vues ; la première valeur est le défaut. */
export const filterValues = {
  maille: ["com", "epci", "aom", "dep", "reg"],
  public: ["any", "driver", "passenger"],
} as const;
export type FilterId = keyof typeof filterValues;
export type Filters = { [K in FilterId]: (typeof filterValues)[K][number] };

/** Vues où l'on choisit un mois, un trimestre, un semestre ou une année. */
export const viewsWithPeriods: ViewId[] = ["chiffres", "flux", "territoires", "incitations"];

export const filtersByView: Record<ViewId, FilterId[]> = {
  mois: [],
  chiffres: [],
  flux: ["maille"],
  territoires: [],
  comportements: ["public"],
  incitations: [],
  donnees: [],
};

const filterIds = Object.keys(filterValues) as FilterId[];

/** Échelons d'observation des flux : seulement ceux plus fins que le territoire. */
export const meshLevelsFor = (type: PerimeterType): Filters["maille"][] => {
  switch (type) {
    case "country":
      return ["com", "epci", "aom", "dep", "reg"];
    case "reg":
      return ["com", "epci", "aom", "dep"];
    case "dep":
      return ["com", "epci", "aom"];
    default:
      return ["com", "epci"];
  }
};

/** Maille des flux et de l'occupation à l'ouverture : l'EPCI au-dessus du département
 * (des dizaines de milliers de flux entre communes), la commune en dessous. */
export const defaultMesh = (type: PerimeterType): Filters["maille"] =>
  type === "country" || type === "reg" ? "epci" : "com";

const defaultFilter = <K extends FilterId>(id: K, type: PerimeterType): Filters[K] =>
  (id === "maille" ? defaultMesh(type) : filterValues[id][0]) as Filters[K];

export interface TerritoryUrlState {
  code: INSEECode;
  type: PerimeterType;
  view: ViewId;
  /** Absent = comparaison par défaut de la vue. */
  comparison?: Comparison;
  /** YYYY-MM ; absent = dernier mois consolidé */
  yearMonth?: string;
  /** Vues avec choix de période : trimestre, semestre ou année (YYYY-Tn, YYYY-Sn, YYYY) ; absent = le mois. */
  periodKey?: string;
  filters: Filters;
}

const defaults = {
  code: "XXXXX",
  type: "country",
  view: "mois",
} as const satisfies Omit<TerritoryUrlState, "yearMonth" | "filters" | "comparison">;

const oneOf = <T extends string>(list: readonly T[], value: string | null, fallback: T): T =>
  list.includes(value as T) ? (value as T) : fallback;

const MONTH_PATTERN = /^\d{4}-(0[1-9]|1[0-2])$/;

export const parseTerritoryUrl = (params: URLSearchParams): TerritoryUrlState => {
  const yearMonth = params.get("mois");
  const periodKey = params.get("periode") ?? "";
  const code = params.get("code");
  const type = oneOf(perimeterTypes, params.get("type"), defaults.type);
  return {
    code: code !== null && code !== "" ? code : defaults.code,
    type,
    view: oneOf(viewIds, params.get("vue"), defaults.view),
    comparison: parseComparison(params.get("comparaison")),
    yearMonth: yearMonth && MONTH_PATTERN.test(yearMonth) ? yearMonth : undefined,
    periodKey: parsePeriod(periodKey) && parsePeriod(periodKey)?.kind !== "mois" ? periodKey : undefined,
    filters: readFilters(params, type),
  };
};

const readFilters = (params: URLSearchParams, type: PerimeterType): Filters => {
  const filters = Object.fromEntries(
    filterIds.map((id) => [id, oneOf<string>(filterValues[id], params.get(id), defaultFilter(id, type))]),
  ) as Filters;
  return { ...filters, maille: oneOf(meshLevelsFor(type), filters.maille, defaultMesh(type)) };
};

export const territoryHref = (
  base: string,
  state: TerritoryUrlState,
  change: Partial<TerritoryUrlState> = {},
): string => {
  const next = { ...state, ...change };
  // Autre territoire : sa propre maille par défaut, sauf maille demandée explicitement.
  const otherTerritory = (change.code ?? state.code) !== state.code || (change.type ?? state.type) !== state.type;
  if (otherTerritory && !change.filters) next.filters = { ...next.filters, maille: defaultMesh(next.type) };
  const params = new URLSearchParams({ code: next.code, type: next.type });
  if (next.view !== defaults.view) params.set("vue", next.view);
  if (next.yearMonth) params.set("mois", next.yearMonth);
  if (next.comparison) params.set("comparaison", next.comparison);
  if (viewsWithPeriods.includes(next.view) && next.periodKey) params.set("periode", next.periodKey);
  for (const id of filtersByView[next.view]) {
    if (next.filters[id] !== defaultFilter(id, next.type)) params.set(id, next.filters[id]);
  }
  return `${base}?${params}`;
};

const toMonth = (year: number, month: number) => `${year}-${String(month).padStart(2, "0")}`;

// Même règle que l'API (period.published_until) et useDashboard : un mois est publié 2 jours après sa fin.
export const lastConsolidatedMonth = (now: Date = new Date()): string => {
  const d = new Date(now.getFullYear(), now.getMonth(), now.getDate() - 2);
  d.setDate(1);
  d.setMonth(d.getMonth() - 1);
  return toMonth(d.getFullYear(), d.getMonth() + 1);
};

export const monthLabel = (yearMonth: string): string => {
  const [year, month] = yearMonth.split("-").map(Number);
  return `${monthList[month - 1].name} ${year}`;
};

export const comparisonLabel = (periodKey: string, comparison: Comparison | undefined): string => {
  if (!comparison) return periodLabel(periodKey);
  return `${periodLabel(periodKey)} ${relativeTo(referencePeriod(periodKey, comparison))}`;
};

export const relativeTo = (periodKey: string): string => {
  const label = periodLabel(periodKey).toLowerCase();
  switch (parsePeriod(periodKey)!.kind) {
    case "mois":
      return `par rapport à ${label}`;
    case "annee":
      return `par rapport à l’${label}`;
    default:
      return `par rapport au ${label}`;
  }
};

export const periodKinds = ["mois", "trimestre", "semestre", "annee"] as const;
export type PeriodKind = (typeof periodKinds)[number];

/** `n` : mois, trimestre ou semestre dans l'année (1 pour une année). */
export interface Period {
  kind: PeriodKind;
  year: number;
  n: number;
}

const perYear: Record<PeriodKind, number> = { mois: 12, trimestre: 4, semestre: 2, annee: 1 };

const PERIOD_PATTERN = /^(\d{4})(?:-(?:(0[1-9]|1[0-2])|T([1-4])|S([12])))?$/;

export const parsePeriod = (value: string): Period | undefined => {
  const m = PERIOD_PATTERN.exec(value);
  if (!m) return undefined;
  const year = Number(m[1]);
  if (m[2]) return { kind: "mois", year, n: Number(m[2]) };
  if (m[3]) return { kind: "trimestre", year, n: Number(m[3]) };
  if (m[4]) return { kind: "semestre", year, n: Number(m[4]) };
  if (value.length === 4) return { kind: "annee", year, n: 1 };
  return undefined;
};

const formatPeriod = ({ kind, year, n }: Period): string =>
  kind === "mois" ? toMonth(year, n) : kind === "trimestre" ? `${year}-T${n}` : kind === "semestre" ? `${year}-S${n}` : `${year}`;

/** Décale de `delta` unités (mois, trimestres…) ; l'index global évite les cas de bord d'année. */
const shift = (p: Period, delta: number): Period => {
  const u = perYear[p.kind];
  const g = p.year * u + (p.n - 1) + delta;
  return { kind: p.kind, year: Math.floor(g / u), n: (g % u) + 1 };
};

const ordinal = (n: number) => (n === 1 ? "1er" : `${n}e`);

export const periodLabel = (periodKey: string): string => {
  const p = parsePeriod(periodKey)!;
  switch (p.kind) {
    case "mois":
      return monthLabel(periodKey);
    case "trimestre":
      return `${ordinal(p.n)} trimestre ${p.year}`;
    case "semestre":
      return `${ordinal(p.n)} semestre ${p.year}`;
    case "annee":
      return `Année ${p.year}`;
  }
};

/** Période comparée : la précédente, ou la même n ans avant. */
export const referencePeriod = (periodKey: string, comparison: Comparison): string => {
  const p = parsePeriod(periodKey)!;
  const years = yearsBefore(comparison);
  return formatPeriod(shift(p, years === 0 ? -1 : -years * perYear[p.kind]));
};


/** Début des données de l'observatoire. */
export const FIRST_YEAR = 2020;

const previousLabels: Record<PeriodKind, string> = {
  mois: "Mois précédent",
  trimestre: "Trimestre précédent",
  semestre: "Semestre précédent",
  annee: "Année précédente",
};

/** Comparaisons dont la référence est dans l'historique ; la période comparée est écrite sous le titre. */
export const comparisonOptions = (periodKey: string): { value: Comparison; label: string }[] => {
  const p = parsePeriod(periodKey)!;
  const option = (value: Comparison, label: string) => ({
    value,
    label,
    year: parsePeriod(referencePeriod(periodKey, value))!.year,
  });
  // Pour une année, la période précédente se confond avec « il y a 1 an ».
  const candidates = [
    ...(p.kind === "annee" ? [] : [option("precedente", previousLabels[p.kind])]),
    ...Array.from({ length: p.year - FIRST_YEAR }, (_, i) =>
      option(i === 0 ? "1an" : `${i + 1}ans`, `Il y a ${i + 1} an${i === 0 ? "" : "s"}`),
    ),
  ];
  return candidates.filter((o) => o.year >= FIRST_YEAR).map(({ value, label }) => ({ value, label }));
};

/** Comparaison de l'URL, sinon défaut de la vue ; repli sur la première disponible. */
export const resolveComparison = (
  requested: Comparison | undefined,
  fallback: Comparison,
  periodKey: string,
): Comparison | undefined => {
  const available = comparisonOptions(periodKey).map((o) => o.value);
  const wanted = requested ?? fallback;
  return available.includes(wanted) ? wanted : available[0];
};

/** Plus ancien de deux mois YYYY-MM ; le second peut manquer. */
export const earliestMonth = (a: string, b: string | undefined): string => (b !== undefined && b < a ? b : a);

/** Périodes complètes au dernier mois consolidé, de la plus récente à janvier de `depuis`. */
export const periodOptions = (kind: PeriodKind, lastMonth: string, since = FIRST_YEAR) => {
  const [year, month] = lastMonth.split("-").map(Number);
  const u = perYear[kind];
  const size = 12 / u;
  const currentPeriod: Period = { kind, year, n: Math.floor((month - 1) / size) + 1 };
  const latest = month % size === 0 ? currentPeriod : shift(currentPeriod, -1);
  const count = (latest.year - since) * u + latest.n;
  return Array.from({ length: Math.max(count, 0) }, (_, i) => {
    const value = formatPeriod(shift(latest, -i));
    // La liste est déjà intitulée « Année » : « Année 2025 » y serait redondant.
    return { value, label: kind === "annee" ? value : periodLabel(value) };
  });
};

export const monthsInPeriod = (periodKey: string): number => 12 / perYear[parsePeriod(periodKey)!.kind];

export const apiPeriod = (periodKey: string): { year: number; month?: number; trimester?: number; semester?: number } => {
  const p = parsePeriod(periodKey)!;
  switch (p.kind) {
    case "mois":
      return { year: p.year, month: p.n };
    case "trimestre":
      return { year: p.year, trimester: p.n };
    case "semestre":
      return { year: p.year, semester: p.n };
    case "annee":
      return { year: p.year };
  }
};

export const monthEnd = (yearMonth: string): string => {
  const [year, month] = yearMonth.split("-").map(Number);
  const day = new Date(year, month, 0).getDate();
  return `${day}/${String(month).padStart(2, "0")}/${year}`;
};

const codeNames: Record<PerimeterType, string | undefined> = {
  com: "Code INSEE",
  dep: "Code INSEE",
  reg: "Code INSEE",
  epci: "SIREN",
  aom: "SIREN",
  custom: "Identifiant",
  country: undefined,
};

export const codeLabel = (type: PerimeterType, code: INSEECode): string | undefined => {
  const name = codeNames[type];
  return name && `${name} ${code}`;
};
