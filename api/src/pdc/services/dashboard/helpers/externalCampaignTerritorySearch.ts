import sql, { type Sql } from "@/lib/pg/sql.ts";
import { TERRITORY_TYPES } from "@/pdc/services/dashboard/dto/ExternalCampaigns.ts";

export type TerritoryType = (typeof TERRITORY_TYPES)[number];
export type TerritorySearch = { q: string; types: readonly TerritoryType[]; limit: number; offset: number };

// Colonne du référentiel géographique par type (libellé dans `l_<colonne>`) : partagée avec la validation de la création.
export const PERIMETER_COLUMN = {
  com: "com",
  epci: "epci",
  aom: "aom",
  dep: "dep",
  reg: "reg",
  country: "country",
} as const;

const MAX_WORDS = 8;
const MAX_WORD_LENGTH = 64;
export const SEARCH_TIMEOUT_MS = 2000;
const STATEMENT_TIMEOUT_CODE = "57014";

// Abbréviation : le mot entier vaut aussi sa forme développée (« st » trouve Strasbourg et Saint-Étienne).
const ABBREVIATIONS: Record<string, string> = { st: "saint", ste: "sainte" };

// Pliage commun à la saisie (ici) et aux libellés (geo.fold_label, migration create-territory-search) : casse, accents, œ æ ß, lettres barrées et macrons.
export const FOLD_MULTI: readonly (readonly [string, string])[] = [["œ", "oe"], ["æ", "ae"], ["ß", "ss"]];
export const FOLD_SINGLE = [
  ..."àâäáãåçéèêëíìîïñóòôöõúùûüýÿ",
  ..."łđøōāīūı",
];
export const FOLD_SINGLE_TO = [..."aaaaaaceeeeiiiinooooouuuuyy", ..."ldooaiui"];

export function foldText(text: string): string {
  let out = text.replaceAll("İ", "i").toLowerCase();
  for (const [from, to] of FOLD_MULTI) out = out.replaceAll(from, to);
  return [...out].map((c) => FOLD_SINGLE_TO[FOLD_SINGLE.indexOf(c)] ?? c).join("");
}

// Mots de la recherche : NFKC (pleine chasse, ligatures), sans caractères de format (ZWJ…), lettres, chiffres et marques seuls
// (tiret, apostrophe, ponctuation, NUL, opérateurs tsquery = séparateurs).
export function searchWords(q: string): string[] {
  return foldText(q.normalize("NFKC").replace(/\p{Cf}/gu, "")).split(/[^\p{L}\p{N}\p{M}]+/u).filter(Boolean)
    .slice(0, MAX_WORDS).map((w) => w.slice(0, MAX_WORD_LENGTH));
}

// Texte pour to_tsquery('simple', …) : chaque mot en préfixe, tous requis. null si aucun mot exploitable.
// Les mots ne contiennent que lettres, chiffres et marques : aucun opérateur tsquery ne passe.
export function tsqueryOf(q: string): string | null {
  const words = searchWords(q);
  const term = (w: string) => ABBREVIATIONS[w] ? `(${w}:* | ${ABBREVIATIONS[w]}:*)` : `${w}:*`;
  return words.length ? words.map(term).join(" & ") : null;
}

// Libellé de comparaison exact : abréviations développées.
export const phraseOf = (q: string): string => searchWords(q).map((w) => ABBREVIATIONS[w] ?? w).join(" ");

// Code exact : un code est en majuscules et chiffres, sinon aucune correspondance de code.
export function exactCodeOf(q: string): string | null {
  return /^[0-9A-Za-z]{1,20}$/.test(q) ? q.toUpperCase() : null;
}

// Dépassement du délai d'une requête (SQLSTATE 57014).
export const isStatementTimeout = (e: unknown): boolean =>
  (e as { fields?: { code?: string } } | null)?.fields?.code === STATEMENT_TIMEOUT_CODE;

// Table geo.territory_search (voir la migration) : un libellé par (type, code), pliage et tsvector précalculés.
// Code exact, libellé égal puis commençant par la saisie, pertinence du libellé, libellé court, ordre stable pour paginer.
export function territorySearchQuery(search: TerritorySearch): Sql {
  const tsquery = tsqueryOf(search.q);
  const exactCode = exactCodeOf(search.q);
  const query = sql`to_tsquery('simple', ${tsquery}::text)`;
  const phrase = phraseOf(search.q);
  return sql`
    SELECT type AS territory_type, code AS territory_code, label AS territory_label
    FROM geo.territory_search
    WHERE type = ANY(${[...search.types]}::text[])
      AND (code = ${exactCode}::text OR ${tsquery === null ? sql`false` : sql`ts @@ ${query}`})
    ORDER BY
      coalesce(code = ${exactCode}::text, false) DESC,
      ${tsquery === null ? sql`false::boolean` : sql`words = ${phrase}::text`} DESC,
      ${tsquery === null ? sql`false::boolean` : sql`starts_with(words, ${phrase}::text)`} DESC,
      ${tsquery === null ? sql`0::real` : sql`ts_rank(ts, ${query})`} DESC,
      char_length(label), label, type, code
    LIMIT ${search.limit} OFFSET ${search.offset}`;
}
