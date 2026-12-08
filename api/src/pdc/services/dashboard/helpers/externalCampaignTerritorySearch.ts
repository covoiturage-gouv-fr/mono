import sql, { join, raw, type Sql } from "@/lib/pg/sql.ts";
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

const ABBREVIATIONS: Record<string, string> = { st: "saint", ste: "sainte" };

// Mots de la recherche : lettres et chiffres seuls (tiret, apostrophe, ponctuation, NUL, opérateurs tsquery = séparateurs).
export function searchWords(q: string): string[] {
  return q.normalize("NFC").toLowerCase().split(/[^\p{L}\p{N}]+/u).filter(Boolean)
    .slice(0, MAX_WORDS).map((w) => ABBREVIATIONS[w] ?? w.slice(0, MAX_WORD_LENGTH));
}

// Texte pour to_tsquery('simple', …) : chaque mot en préfixe, tous requis. null si aucun mot exploitable.
// Les mots ne contiennent que des lettres et chiffres : aucun opérateur tsquery ne passe.
export function tsqueryOf(q: string): string | null {
  const words = searchWords(q);
  return words.length ? words.map((w) => `${w}:*`).join(" & ") : null;
}

// Code exact : un code est en majuscules et chiffres, sinon aucune correspondance de code.
export function exactCodeOf(q: string): string | null {
  return /^[0-9A-Za-z]{1,20}$/.test(q) ? q.toUpperCase() : null;
}

// Casse et accents ignorés, œ et æ développés ; même pliage des deux côtés (libellé et recherche), sans extension Postgres.
const FOLD_FROM = "àâäáãåçéèêëíìîïñóòôöõúùûüýÿ";
const FOLD_TO = "aaaaaaceeeeiiiinooooouuuuyy";
export const foldSql = (expr: Sql): Sql =>
  sql`translate(replace(replace(lower(${expr}), 'œ', 'oe'), 'æ', 'ae'), ${raw(`'${FOLD_FROM}'`)}, ${
    raw(`'${FOLD_TO}'`)
  })`;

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
    WHERE year = geo.get_latest_millesime() AND ${code} IS NOT NULL AND ${label} IS NOT NULL AND ${code}::text ~ ${pattern}
    GROUP BY ${code}`;
}

// Code exact, libellé égal puis commençant par la saisie, pertinence du libellé, libellé court, ordre stable pour paginer.
export function territorySearchQuery(search: TerritorySearch): Sql {
  const tsquery = tsqueryOf(search.q);
  const exactCode = exactCodeOf(search.q);
  const query = sql`to_tsquery('simple', ${foldSql(sql`${tsquery}::text`)})`;
  const phrase = foldSql(sql`${searchWords(search.q).join(" ")}::text`);
  return sql`
    WITH candidates AS (${join(search.types.map(candidates), " UNION ALL ")}),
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
      ${tsquery === null ? sql`false::boolean` : sql`words = ${phrase}`} DESC,
      ${tsquery === null ? sql`false::boolean` : sql`starts_with(words, ${phrase})`} DESC,
      ${tsquery === null ? sql`0::real` : sql`ts_rank(vector, ${query})`} DESC,
      char_length(territory_label), territory_label, territory_type, territory_code
    LIMIT ${search.limit} OFFSET ${search.offset}`;
}
