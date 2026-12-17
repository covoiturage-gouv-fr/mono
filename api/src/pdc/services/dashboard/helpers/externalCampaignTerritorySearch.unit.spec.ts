import { assertEquals, assertStringIncludes } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { readFileSync } from "node:fs";
import { CODE_BY_TYPE, TERRITORY_TYPES } from "@/pdc/services/dashboard/dto/ExternalCampaigns.ts";
import {
  exactCodeOf,
  FOLD_MULTI,
  FOLD_SINGLE,
  FOLD_SINGLE_TO,
  foldText,
  isStatementTimeout,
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
    assertStringIncludes(flat, "ORDER BY coalesce(code = $4::text, false) DESC, words = $");
    assertStringIncludes(flat, "starts_with(words, $");
    assertEquals(flat.indexOf("starts_with(words") < flat.indexOf("ts_rank("), true);
    assertEquals(values.includes("saint etienne"), true);
    assertStringIncludes(text, "char_length(label), label, type, code");
    assertStringIncludes(text, "LIMIT $");
  });

  it("lit la seule table précalculée : ni géométrie, ni pliage, ni tsvector au moment de la requête", () => {
    const { text } = territorySearchQuery(search("saint"));
    assertStringIncludes(text, "FROM geo.territory_search");
    for (const forbidden of ["geo.perimeters", "territory.territory_group", "to_tsvector", "translate(", "lower("]) {
      assertEquals(text.includes(forbidden), false, forbidden);
    }
    assertEquals(/unaccent|similarity|%\s/.test(text), false);
  });

  it("types demandés en paramètre, filtre ts sur la table", () => {
    const { text, values } = territorySearchQuery(search("saint", ["com", "custom"]));
    assertStringIncludes(text, "type = ANY($1::text[])");
    assertEquals(values[0], ["com", "custom"]);
    assertStringIncludes(text, "ts @@ to_tsquery('simple', $");
  });

  it("dépassement de délai : SQLSTATE 57014 seulement", () => {
    assertEquals(isStatementTimeout({ fields: { code: "57014" } }), true);
    assertEquals(isStatementTimeout({ fields: { code: "23505" } }), false);
    assertEquals(isStatementTimeout(new Error("57014")), false);
    assertEquals(isStatementTimeout(null), false);
  });
});

describe("recherche de territoires : alignement avec la migration", () => {
  const migration = readFileSync(
    new URL("../../../../db/migrations/20261209100000-create-territory-search.sql", import.meta.url),
    "utf8",
  );

  it("geo.fold_label plie les mêmes lettres que foldText", () => {
    assertStringIncludes(migration, `'${FOLD_SINGLE.join("")}'`);
    assertStringIncludes(migration, `'${FOLD_SINGLE_TO.join("")}'`);
    for (const [from, to] of FOLD_MULTI) assertStringIncludes(migration, `'${from}', '${to}'`);
    assertStringIncludes(migration, "replace(label, 'İ', 'i')");
    assertEquals(FOLD_SINGLE.length, FOLD_SINGLE_TO.length);
  });

  it("codes acceptés : mêmes motifs que la validation de création", () => {
    for (const type of TERRITORY_TYPES) {
      assertStringIncludes(migration, CODE_BY_TYPE[type].source.replace(/^\^|\$$/g, ""));
    }
  });
});
