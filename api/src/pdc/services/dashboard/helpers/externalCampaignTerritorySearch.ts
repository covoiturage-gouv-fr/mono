import sql, { empty, join, raw, type Sql } from "@/lib/pg/sql.ts";
import { CODE_BY_TYPE, TERRITORY_TYPES } from "@/pdc/services/dashboard/dto/ExternalCampaigns.ts";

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
// France = XXXXX ; 99100 est son doublon dans le référentiel.
export const FRANCE_DUPLICATE_CODE = "99100";

// Abbréviation : le mot entier vaut aussi sa forme développée (« st » trouve Strasbourg et Saint-Étienne).
const ABBREVIATIONS: Record<string, string> = { st: "saint", ste: "sainte" };

// Pliage commun à la saisie (ici) et aux libellés (SQL) : casse, accents, œ æ ß, lettres barrées et macrons.
const FOLD_MULTI: readonly (readonly [string, string])[] = [["œ", "oe"], ["æ", "ae"], ["ß", "ss"]];
const FOLD_SINGLE = [
  ..."àâäáãåçéèêëíìîïñóòôöõúùûüýÿ",
  ..."łđøōāīūı",
];
const FOLD_SINGLE_TO = [..."aaaaaaceeeeiiiinooooouuuuyy", ..."ldooaiui"];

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

// Même pliage que foldText, côté libellé et sans extension Postgres.
export const foldSql = (expr: Sql): Sql => {
  const multi = FOLD_MULTI.reduce(
    (e, [from, to]) => sql`replace(${e}, ${raw(`'${from}'`)}, ${raw(`'${to}'`)})`,
    sql`lower(replace(${expr}, 'İ', 'i'))`,
  );
  return sql`translate(${multi}, ${raw(`'${FOLD_SINGLE.join("")}'`)}, ${raw(`'${FOLD_SINGLE_TO.join("")}'`)})`;
};

// Dépassement du délai d'une requête (SQLSTATE 57014).
export const isStatementTimeout = (e: unknown): boolean =>
  (e as { fields?: { code?: string } } | null)?.fields?.code === STATEMENT_TIMEOUT_CODE;

// Un couple (type, code) distinct avec un seul libellé ; seuls les codes acceptés à la création sont proposés.
function candidates(type: TerritoryType): Sql {
  const pattern = CODE_BY_TYPE[type].source;
  if (type === "custom") {
    return sql`
      SELECT 'custom'::text AS territory_type, _id::text AS territory_code, name::text AS territory_label
      FROM territory.territory_group
      WHERE deleted_at IS NULL AND name IS NOT NULL AND _id::text ~ ${pattern}`;
  }
  const code = raw(PERIMETER_COLUMN[type]);
  const label = raw(`l_${PERIMETER_COLUMN[type]}`);
  return sql`
    SELECT ${type}::text AS territory_type, ${code}::text AS territory_code, min(${label})::text AS territory_label
    FROM geo.perimeters
    WHERE year = (SELECT year FROM y) AND ${code} IS NOT NULL AND ${label} IS NOT NULL AND ${code}::text ~ ${pattern}
      ${type === "country" ? sql`AND ${code}::text <> ${FRANCE_DUPLICATE_CODE}` : empty}
    GROUP BY ${code}`;
}

// Code exact, libellé égal puis commençant par la saisie, pertinence du libellé, libellé court, ordre stable pour paginer.
export function territorySearchQuery(search: TerritorySearch): Sql {
  const tsquery = tsqueryOf(search.q);
  const exactCode = exactCodeOf(search.q);
  const query = sql`to_tsquery('simple', ${tsquery}::text)`;
  const phrase = phraseOf(search.q);
  return sql`
    WITH y AS MATERIALIZED (SELECT geo.get_latest_millesime() AS year),
    candidates AS (${join(search.types.map(candidates), " UNION ALL ")}),
    folded AS (
      SELECT c.*,
        to_tsvector('simple', ${foldSql(sql`c.territory_label`)}) AS vector,
        btrim(regexp_replace(${foldSql(sql`c.territory_label`)}, '[^[:alnum:]]+', ' ', 'g')) AS words,
        coalesce(c.territory_code = ${exactCode}::text, false) AS exact
      FROM candidates c
    )
    SELECT territory_type, territory_code, territory_label
    FROM folded
    WHERE exact OR ${tsquery === null ? sql`false` : sql`vector @@ ${query}`}
    ORDER BY
      exact DESC,
      ${tsquery === null ? sql`false::boolean` : sql`words = ${phrase}::text`} DESC,
      ${tsquery === null ? sql`false::boolean` : sql`starts_with(words, ${phrase}::text)`} DESC,
      ${tsquery === null ? sql`0::real` : sql`ts_rank(vector, ${query})`} DESC,
      char_length(territory_label), territory_label, territory_type, territory_code
    LIMIT ${search.limit} OFFSET ${search.offset}`;
}
