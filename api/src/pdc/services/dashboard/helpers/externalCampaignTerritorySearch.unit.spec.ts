import { assertEquals, assertStringIncludes } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import sql from "@/lib/pg/sql.ts";
import { TERRITORY_TYPES } from "@/pdc/services/dashboard/dto/ExternalCampaigns.ts";
import {
  exactCodeOf,
  foldSql,
  foldText,
  isStatementTimeout,
  PERIMETER_COLUMN,
  phraseOf,
  searchWords,
  territorySearchQuery,
  tsqueryOf,
} from "./externalCampaignTerritorySearch.ts";

const search = (q: string, types: readonly (typeof TERRITORY_TYPES)[number][] = TERRITORY_TYPES) => ({
  q,
  types,
  limit: 20,
  offset: 0,
});

describe("recherche de territoires : mots et tsquery", () => {
  it("chaque mot devient un préfixe, tous requis", () => {
    assertEquals(tsqueryOf("saint etienne"), "saint:* & etienne:*");
  });

  it("tiret et apostrophe séparent les mots", () => {
    assertEquals(tsqueryOf("Saint-Étienne"), "saint:* & etienne:*");
    assertEquals(tsqueryOf("L'Isle"), "l:* & isle:*");
    assertEquals(tsqueryOf("L’Isle-Adam"), "l:* & isle:* & adam:*");
  });

  it("aucun opérateur tsquery ne passe", () => {
    assertEquals(tsqueryOf("'):*|!"), null);
    assertEquals(tsqueryOf("a') | (b & !c):* <-> d\\"), "a:* & b:* & c:* & d:*");
    for (const q of ["x'); DROP TABLE geo.perimeters;--", "a&b|c!d(e)f:g*h<i>j\\k"]) {
      assertEquals(/[^\p{L}\p{N}:* &]/u.test(tsqueryOf(q)!), false, q);
    }
  });

  it("NUL et caractères de contrôle sont des séparateurs", () => {
    assertEquals(tsqueryOf("ab\u0000cd\tef"), "ab:* & cd:* & ef:*");
    assertEquals(tsqueryOf("\u0000\u0000"), null);
  });

  it("mots limités en nombre et en longueur", () => {
    const words = searchWords("a b c d e f g h i j k");
    assertEquals(words.length, 8);
    assertEquals(searchWords("x".repeat(500))[0].length, 64);
  });

  it("st et ste sont développés, mots entiers seulement", () => {
    assertEquals(tsqueryOf("St-Etienne"), "(st:* | saint:*) & etienne:*");
    assertEquals(tsqueryOf("STE Foy"), "(ste:* | sainte:*) & foy:*");
    assertEquals(tsqueryOf("st"), "(st:* | saint:*)");
    assertEquals(tsqueryOf("stade"), "stade:*");
    assertEquals(phraseOf("St-Etienne"), "saint etienne");
  });

  it("la casse est ramenée en minuscules, les accents sont pliés côté SQL", () => {
    assertEquals(tsqueryOf("ÉLAN"), "elan:*");
  });

  it("normalisation Unicode : pleine chasse, invisibles, ligatures, lettres barrées, macrons", () => {
    assertEquals(tsqueryOf("ｌｙｏｎ"), "lyon:*");
    assertEquals(tsqueryOf("ly\u200Don"), "lyon:*");
    assertEquals(tsqueryOf("ly\u200Bon\u2060"), "lyon:*");
    assertEquals(tsqueryOf("straße"), "strasse:*");
    assertEquals(tsqueryOf("łodz"), "lodz:*");
    assertEquals(tsqueryOf("Đà"), "da:*");
    assertEquals(tsqueryOf("Tromsø"), "tromso:*");
    assertEquals(tsqueryOf("Tōkyō Ālī Īle Ūr"), "tokyo:* & ali:* & ile:* & ur:*");
    assertEquals(foldText("àéÿłđøōāīūı"), "aeyldooaiui");
    assertEquals(tsqueryOf("İstanbul ıstanbul"), "istanbul:* & istanbul:*");
    assertEquals(tsqueryOf("ﬁnistère"), "finistere:*");
    assertEquals(tsqueryOf("cœur æon"), "coeur:* & aeon:*");
  });

  it("NFD et NFC donnent la même requête, la marque reste attachée au mot", () => {
    assertEquals(tsqueryOf("Saint-E\u0301tienne"), tsqueryOf("Saint-Étienne"));
    assertEquals(tsqueryOf("e\u0301lan"), "elan:*");
    assertEquals(searchWords("x\u0323y"), ["x\u0323y"]);
  });

  it("code exact : lettres et chiffres seuls, en majuscules", () => {
    assertEquals(exactCodeOf("42218"), "42218");
    assertEquals(exactCodeOf("2a004"), "2A004");
    assertEquals(exactCodeOf("saint etienne"), null);
    assertEquals(exactCodeOf("12\u0000"), null);
    assertEquals(exactCodeOf("1".repeat(21)), null);
  });
});

describe("recherche de territoires : requête", () => {
  it("n'interpole jamais la saisie : tout passe en paramètre", () => {
    const hostile = "x'); DROP TABLE geo.perimeters;--";
    const query = territorySearchQuery(search(hostile));
    assertEquals(query.text.includes("DROP"), false);
    assertEquals(query.text.includes(hostile), false);
    assertEquals(query.values.includes("x:* & drop:* & table:* & geo:* & perimeters:*"), true);
  });

  it("saisie sans mot : seul le code exact peut correspondre", () => {
    const query = territorySearchQuery(search("'):*|!"));
    assertEquals(query.text.includes("to_tsquery"), false);
    assertEquals(query.values.includes(null), true);
  });

  it("code exact, libellé égal, libellé commençant par, pertinence, libellé court, libellé, type, code", () => {
    const { text, values } = territorySearchQuery(search("Saint-Étienne"));
    const flat = text.replace(/\s+/g, " ");
    assertStringIncludes(flat, "ORDER BY exact DESC, words = $");
    assertStringIncludes(flat, "starts_with(words, $");
    assertEquals(flat.indexOf("starts_with(words") < flat.indexOf("ts_rank("), true);
    assertEquals(values.includes("saint etienne"), true);
    assertStringIncludes(text, "char_length(territory_label), territory_label, territory_type, territory_code");
    assertStringIncludes(text, "LIMIT $");
  });

  it("natif Postgres : ni unaccent ni pg_trgm", () => {
    const { text } = territorySearchQuery(search("saint"));
    assertEquals(/unaccent|similarity|%\s/.test(text), false);
    assertStringIncludes(text, "translate(replace(replace(replace(lower(");
  });

  it("une branche par type demandé, sur le millésime le plus récent", () => {
    const { text } = territorySearchQuery(search("saint", ["com", "custom"]));
    assertEquals(text.split("UNION ALL").length, 2);
    assertEquals(text.split("get_latest_millesime()").length, 2);
    assertStringIncludes(
      text.replace(/\s+/g, " "),
      "WITH y AS MATERIALIZED (SELECT geo.get_latest_millesime() AS year)",
    );
    assertEquals(text.split("year = (SELECT year FROM y)").length, 2);
    assertEquals(/year\s*=\s*geo\./.test(text), false);
    assertStringIncludes(text, "territory.territory_group");
    assertStringIncludes(text, "deleted_at IS NULL");
    assertEquals(text.includes("l_epci"), false);
  });

  it("tous les types géographiques lisent le même millésime calculé une fois", () => {
    const { text } = territorySearchQuery(search("saint"));
    assertEquals(text.split("get_latest_millesime()").length, 2);
    assertEquals(text.split("year = (SELECT year FROM y)").length, 7);
  });

  it("France : le doublon 99100 est exclu des seuls candidats pays", () => {
    const country = territorySearchQuery(search("france", ["country"]));
    assertEquals(country.values.includes("99100"), true);
    assertStringIncludes(country.text, "country::text <> $");
    assertEquals(territorySearchQuery(search("france", ["com"])).values.includes("99100"), false);
  });

  it("le pliage SQL des libellés couvre les mêmes lettres que celui de la saisie", () => {
    const { text } = foldSql(sql`x`);
    for (const c of ["œ", "æ", "ß", "ł", "đ", "ø", "ō", "ā", "ī", "ū", "ı", "İ"]) assertStringIncludes(text, c);
  });

  it("dépassement de délai : SQLSTATE 57014 seulement", () => {
    assertEquals(isStatementTimeout({ fields: { code: "57014" } }), true);
    assertEquals(isStatementTimeout({ fields: { code: "23505" } }), false);
    assertEquals(isStatementTimeout(new Error("57014")), false);
    assertEquals(isStatementTimeout(null), false);
  });

  it("mêmes colonnes que la validation : chaque type géographique lit sa colonne et son libellé", () => {
    for (const [type, column] of Object.entries(PERIMETER_COLUMN)) {
      const { text } = territorySearchQuery(search("saint", [type as "com"]));
      assertStringIncludes(text, `l_${column}`);
    }
  });

  it("seuls les codes acceptés à la création sont proposés", () => {
    const { values } = territorySearchQuery(search("saint", ["com", "country", "custom"]));
    assertEquals(values.includes("^([0-9]{5}|2[AB][0-9]{3})$"), true);
    assertEquals(values.includes("^(XXXXX|99[0-9]{3})$"), true);
    assertEquals(values.includes("^[1-9][0-9]{0,8}$"), true);
  });
});
