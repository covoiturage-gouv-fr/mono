import { INSEECode, PerimeterType, perimeterTypes } from "@/interfaces/observatoire/Perimeter";
import { monthList } from "./lists";

export const vueIds = [
  "mois",
  "chiffres",
  "flux",
  "incitations",
  "donnees",
] as const;
export type VueId = (typeof vueIds)[number];

/** Période précédente, ou même période n ans avant. */
export type Comparaison = "precedente" | "1an" | `${number}ans`;

const COMPARAISON = /^(?:precedente|1an|(?:[2-9]|[1-9]\d)ans)$/;

const parseComparaison = (value: string | null): Comparaison =>
  value !== null && COMPARAISON.test(value) ? (value as Comparaison) : "precedente";

const ansAvant = (c: Comparaison): number => (c === "precedente" ? 0 : parseInt(c, 10));

/** Filtres propres à certaines vues ; la première valeur est le défaut. */
export const filtresValeurs = {
  maille: ["com", "epci", "aom", "dep", "reg"],
} as const;
export type FiltreId = keyof typeof filtresValeurs;
export type Filtres = { [K in FiltreId]: (typeof filtresValeurs)[K][number] };

/** Vues où l'on choisit un mois, un trimestre, un semestre ou une année. */
export const vuesAvecPeriodes: VueId[] = ["chiffres", "flux", "incitations"];

export const filtresParVue: Record<VueId, FiltreId[]> = {
  mois: [],
  chiffres: [],
  flux: ["maille"],
  incitations: [],
  donnees: [],
};

const filtreIds = Object.keys(filtresValeurs) as FiltreId[];

/** Échelons d'observation des flux : seulement ceux plus fins que le territoire. */
export const maillesPour = (type: PerimeterType): Filtres["maille"][] => {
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

export interface TerritoireUrlState {
  code: INSEECode;
  type: PerimeterType;
  vue: VueId;
  comparaison: Comparaison;
  /** YYYY-MM ; absent = dernier mois consolidé */
  mois?: string;
  /** Vues avec choix de période : trimestre, semestre ou année (YYYY-Tn, YYYY-Sn, YYYY) ; absent = le mois. */
  periode?: string;
  filtres: Filtres;
}

const defaults = {
  code: "XXXXX",
  type: "country",
  vue: "mois",
  comparaison: "precedente",
} as const satisfies Omit<TerritoireUrlState, "mois" | "filtres">;

const oneOf = <T extends string>(list: readonly T[], value: string | null, fallback: T): T =>
  list.includes(value as T) ? (value as T) : fallback;

const MOIS = /^\d{4}-(0[1-9]|1[0-2])$/;

export const parseTerritoireUrl = (params: URLSearchParams): TerritoireUrlState => {
  const mois = params.get("mois");
  const periode = params.get("periode") ?? "";
  const code = params.get("code");
  const type = oneOf(perimeterTypes, params.get("type"), defaults.type);
  return {
    code: code !== null && code !== "" ? code : defaults.code,
    type,
    vue: oneOf(vueIds, params.get("vue"), defaults.vue),
    comparaison: parseComparaison(params.get("comparaison")),
    mois: mois && MOIS.test(mois) ? mois : undefined,
    periode: parsePeriode(periode) && parsePeriode(periode)?.kind !== "mois" ? periode : undefined,
    filtres: lireFiltres(params, type),
  };
};

const lireFiltres = (params: URLSearchParams, type: PerimeterType): Filtres => {
  const filtres = Object.fromEntries(
    filtreIds.map((id) => [id, oneOf<string>(filtresValeurs[id], params.get(id), filtresValeurs[id][0])]),
  ) as Filtres;
  return { ...filtres, maille: oneOf(maillesPour(type), filtres.maille, "com") };
};

export const territoireHref = (
  base: string,
  state: TerritoireUrlState,
  change: Partial<TerritoireUrlState> = {},
): string => {
  const next = { ...state, ...change };
  const params = new URLSearchParams({ code: next.code, type: next.type });
  if (next.vue !== defaults.vue) params.set("vue", next.vue);
  if (next.mois) params.set("mois", next.mois);
  if (next.comparaison !== defaults.comparaison) params.set("comparaison", next.comparaison);
  if (vuesAvecPeriodes.includes(next.vue) && next.periode) params.set("periode", next.periode);
  for (const id of filtresParVue[next.vue]) {
    if (next.filtres[id] !== filtresValeurs[id][0]) params.set(id, next.filtres[id]);
  }
  return `${base}?${params}`;
};

const toMois = (year: number, month: number) => `${year}-${String(month).padStart(2, "0")}`;

// Même règle que useDashboard : un mois est consolidé 7 jours après sa fin.
export const lastConsolidatedMonth = (now: Date = new Date()): string => {
  const d = new Date(now.getFullYear(), now.getMonth(), now.getDate() - 7);
  d.setDate(1);
  d.setMonth(d.getMonth() - 1);
  return toMois(d.getFullYear(), d.getMonth() + 1);
};

export const moisLabel = (mois: string): string => {
  const [year, month] = mois.split("-").map(Number);
  return `${monthList[month - 1].name} ${year}`;
};

export const comparaisonLabel = (periode: string, comparaison: Comparaison | undefined): string => {
  if (!comparaison) return periodeLabel(periode);
  return `${periodeLabel(periode)} ${parRapportA(periodeReference(periode, comparaison))}`;
};

export const parRapportA = (periode: string): string => {
  const label = periodeLabel(periode).toLowerCase();
  switch (parsePeriode(periode)!.kind) {
    case "mois":
      return `par rapport à ${label}`;
    case "annee":
      return `par rapport à l’${label}`;
    default:
      return `par rapport au ${label}`;
  }
};

export const periodeKinds = ["mois", "trimestre", "semestre", "annee"] as const;
export type PeriodeKind = (typeof periodeKinds)[number];

/** `n` : mois, trimestre ou semestre dans l'année (1 pour une année). */
export interface Periode {
  kind: PeriodeKind;
  year: number;
  n: number;
}

const parAn: Record<PeriodeKind, number> = { mois: 12, trimestre: 4, semestre: 2, annee: 1 };

const PERIODE = /^(\d{4})(?:-(?:(0[1-9]|1[0-2])|T([1-4])|S([12])))?$/;

export const parsePeriode = (value: string): Periode | undefined => {
  const m = PERIODE.exec(value);
  if (!m) return undefined;
  const year = Number(m[1]);
  if (m[2]) return { kind: "mois", year, n: Number(m[2]) };
  if (m[3]) return { kind: "trimestre", year, n: Number(m[3]) };
  if (m[4]) return { kind: "semestre", year, n: Number(m[4]) };
  if (value.length === 4) return { kind: "annee", year, n: 1 };
  return undefined;
};

const formatPeriode = ({ kind, year, n }: Periode): string =>
  kind === "mois" ? toMois(year, n) : kind === "trimestre" ? `${year}-T${n}` : kind === "semestre" ? `${year}-S${n}` : `${year}`;

/** Décale de `delta` unités (mois, trimestres…) ; l'index global évite les cas de bord d'année. */
const decale = (p: Periode, delta: number): Periode => {
  const u = parAn[p.kind];
  const g = p.year * u + (p.n - 1) + delta;
  return { kind: p.kind, year: Math.floor(g / u), n: (g % u) + 1 };
};

const ordinal = (n: number) => (n === 1 ? "1er" : `${n}e`);

export const periodeLabel = (periode: string): string => {
  const p = parsePeriode(periode)!;
  switch (p.kind) {
    case "mois":
      return moisLabel(periode);
    case "trimestre":
      return `${ordinal(p.n)} trimestre ${p.year}`;
    case "semestre":
      return `${ordinal(p.n)} semestre ${p.year}`;
    case "annee":
      return `Année ${p.year}`;
  }
};

/** Période comparée : la précédente, ou la même n ans avant. */
export const periodeReference = (periode: string, comparaison: Comparaison): string => {
  const p = parsePeriode(periode)!;
  const ans = ansAvant(comparaison);
  return formatPeriode(decale(p, ans === 0 ? -1 : -ans * parAn[p.kind]));
};


/** Début des données de l'observatoire. */
export const PREMIERE_ANNEE = 2020;

const precedenteLabels: Record<PeriodeKind, string> = {
  mois: "Mois précédent",
  trimestre: "Trimestre précédent",
  semestre: "Semestre précédent",
  annee: "Année précédente",
};

/** Comparaisons dont la référence est dans l'historique ; la période comparée est écrite sous le titre. */
export const comparaisonOptions = (periode: string): { value: Comparaison; label: string }[] => {
  const p = parsePeriode(periode)!;
  const option = (value: Comparaison, label: string) => ({
    value,
    label,
    year: parsePeriode(periodeReference(periode, value))!.year,
  });
  // Pour une année, la période précédente se confond avec « il y a 1 an ».
  const candidates = [
    ...(p.kind === "annee" ? [] : [option("precedente", precedenteLabels[p.kind])]),
    ...Array.from({ length: p.year - PREMIERE_ANNEE }, (_, i) =>
      option(i === 0 ? "1an" : `${i + 1}ans`, `Il y a ${i + 1} an${i === 0 ? "" : "s"}`),
    ),
  ];
  return candidates.filter((o) => o.year >= PREMIERE_ANNEE).map(({ value, label }) => ({ value, label }));
};

/** Périodes complètes au dernier mois consolidé, de la plus récente à janvier de `depuis`. */
export const periodeOptions = (kind: PeriodeKind, dernierMois: string, depuis = PREMIERE_ANNEE) => {
  const [year, month] = dernierMois.split("-").map(Number);
  const u = parAn[kind];
  const taille = 12 / u;
  const courante: Periode = { kind, year, n: Math.floor((month - 1) / taille) + 1 };
  const derniere = month % taille === 0 ? courante : decale(courante, -1);
  const count = (derniere.year - depuis) * u + derniere.n;
  return Array.from({ length: Math.max(count, 0) }, (_, i) => {
    const value = formatPeriode(decale(derniere, -i));
    // La liste est déjà intitulée « Année » : « Année 2025 » y serait redondant.
    return { value, label: kind === "annee" ? value : periodeLabel(value) };
  });
};

export const periodeApi = (periode: string): { year: number; month?: number; trimester?: number; semester?: number } => {
  const p = parsePeriode(periode)!;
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

export const finDeMois = (mois: string): string => {
  const [year, month] = mois.split("-").map(Number);
  const jour = new Date(year, month, 0).getDate();
  return `${jour}/${String(month).padStart(2, "0")}/${year}`;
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
