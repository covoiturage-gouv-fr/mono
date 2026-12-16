import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertStringIncludes } from "#/lib/test/assert.ts";
import { readFileSync } from "node:fs";
import { CODE_BY_TYPE, TERRITORY_TYPES } from "#/pdc/services/dashboard/dto/ExternalCampaigns.ts";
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
    assert.deepStrictEqual(tsqueryOf("saint etienne"), "saint:* & etienne:*");
  });

  it("tiret et apostrophe séparent les mots", () => {
    assert.deepStrictEqual(tsqueryOf("Saint-Étienne"), "saint:* & etienne:*");
    assert.deepStrictEqual(tsqueryOf("L'Isle"), "l:* & isle:*");
    assert.deepStrictEqual(tsqueryOf("L’Isle-Adam"), "l:* & isle:* & adam:*");
  });

  it("aucun opérateur tsquery ne passe", () => {
    assert.deepStrictEqual(tsqueryOf("'):*|!"), null);
    assert.deepStrictEqual(tsqueryOf("a') | (b & !c):* <-> d\\"), "a:* & b:* & c:* & d:*");
    for (const q of ["x'); DROP TABLE geo.perimeters;--", "a&b|c!d(e)f:g*h<i>j\\k"]) {
      assert.deepStrictEqual(/[^\p{L}\p{N}:* &]/u.test(tsqueryOf(q)!), false, q);
    }
  });

  it("NUL et caractères de contrôle sont des séparateurs", () => {
    assert.deepStrictEqual(tsqueryOf("ab\u0000cd\tef"), "ab:* & cd:* & ef:*");
    assert.deepStrictEqual(tsqueryOf("\u0000\u0000"), null);
  });

  it("mots limités en nombre et en longueur", () => {
    const words = searchWords("a b c d e f g h i j k");
    assert.deepStrictEqual(words.length, 8);
    assert.deepStrictEqual(searchWords("x".repeat(500))[0].length, 64);
  });

  it("st et ste sont développés, mots entiers seulement", () => {
    assert.deepStrictEqual(tsqueryOf("St-Etienne"), "(st:* | saint:*) & etienne:*");
    assert.deepStrictEqual(tsqueryOf("STE Foy"), "(ste:* | sainte:*) & foy:*");
    assert.deepStrictEqual(tsqueryOf("st"), "(st:* | saint:*)");
    assert.deepStrictEqual(tsqueryOf("stade"), "stade:*");
    assert.deepStrictEqual(phraseOf("St-Etienne"), "saint etienne");
  });

  it("la casse est ramenée en minuscules, les accents sont pliés côté SQL", () => {
    assert.deepStrictEqual(tsqueryOf("ÉLAN"), "elan:*");
  });

  it("normalisation Unicode : pleine chasse, invisibles, ligatures, lettres barrées, macrons", () => {
    assert.deepStrictEqual(tsqueryOf("ｌｙｏｎ"), "lyon:*");
    assert.deepStrictEqual(tsqueryOf("ly\u200Don"), "lyon:*");
    assert.deepStrictEqual(tsqueryOf("ly\u200Bon\u2060"), "lyon:*");
    assert.deepStrictEqual(tsqueryOf("straße"), "strasse:*");
    assert.deepStrictEqual(tsqueryOf("łodz"), "lodz:*");
    assert.deepStrictEqual(tsqueryOf("Đà"), "da:*");
    assert.deepStrictEqual(tsqueryOf("Tromsø"), "tromso:*");
    assert.deepStrictEqual(tsqueryOf("Tōkyō Ālī Īle Ūr"), "tokyo:* & ali:* & ile:* & ur:*");
    assert.deepStrictEqual(foldText("àéÿłđøōāīūı"), "aeyldooaiui");
    assert.deepStrictEqual(tsqueryOf("İstanbul ıstanbul"), "istanbul:* & istanbul:*");
    assert.deepStrictEqual(tsqueryOf("ﬁnistère"), "finistere:*");
    assert.deepStrictEqual(tsqueryOf("cœur æon"), "coeur:* & aeon:*");
  });

  it("NFD et NFC donnent la même requête, la marque reste attachée au mot", () => {
    assert.deepStrictEqual(tsqueryOf("Saint-E\u0301tienne"), tsqueryOf("Saint-Étienne"));
    assert.deepStrictEqual(tsqueryOf("e\u0301lan"), "elan:*");
    assert.deepStrictEqual(searchWords("x\u0323y"), ["x\u0323y"]);
  });

  it("code exact : lettres et chiffres seuls, en majuscules", () => {
    assert.deepStrictEqual(exactCodeOf("42218"), "42218");
    assert.deepStrictEqual(exactCodeOf("2a004"), "2A004");
    assert.deepStrictEqual(exactCodeOf("saint etienne"), null);
    assert.deepStrictEqual(exactCodeOf("12\u0000"), null);
    assert.deepStrictEqual(exactCodeOf("1".repeat(21)), null);
  });
});

describe("recherche de territoires : requête", () => {
  it("n'interpole jamais la saisie : tout passe en paramètre", () => {
    const hostile = "x'); DROP TABLE geo.perimeters;--";
    const query = territorySearchQuery(search(hostile));
    assert.deepStrictEqual(query.text.includes("DROP"), false);
    assert.deepStrictEqual(query.text.includes(hostile), false);
    assert.deepStrictEqual(query.values.includes("x:* & drop:* & table:* & geo:* & perimeters:*"), true);
  });

  it("saisie sans mot : seul le code exact peut correspondre", () => {
    const query = territorySearchQuery(search("'):*|!"));
    assert.deepStrictEqual(query.text.includes("to_tsquery"), false);
    assert.deepStrictEqual(query.values.includes(null), true);
  });

  it("code exact, libellé égal, libellé commençant par, pertinence, libellé court, libellé, type, code", () => {
    const { text, values } = territorySearchQuery(search("Saint-Étienne"));
    const flat = text.replace(/\s+/g, " ");
    assertStringIncludes(flat, "ORDER BY coalesce(code = $4::text, false) DESC, words = $");
    assertStringIncludes(flat, "starts_with(words, $");
    assert.deepStrictEqual(flat.indexOf("starts_with(words") < flat.indexOf("ts_rank("), true);
    assert.deepStrictEqual(values.includes("saint etienne"), true);
    assertStringIncludes(text, "char_length(label), label, type, code");
    assertStringIncludes(text, "LIMIT $");
  });

  it("lit la seule table précalculée : ni géométrie, ni pliage, ni tsvector au moment de la requête", () => {
    const { text } = territorySearchQuery(search("saint"));
    assertStringIncludes(text, "FROM geo.territory_search");
    for (const forbidden of ["geo.perimeters", "territory.territory_group", "to_tsvector", "translate(", "lower("]) {
      assert.deepStrictEqual(text.includes(forbidden), false, forbidden);
    }
    assert.deepStrictEqual(/unaccent|similarity|%\s/.test(text), false);
  });

  it("types demandés en paramètre, filtre ts sur la table", () => {
    const { text, values } = territorySearchQuery(search("saint", ["com", "custom"]));
    assertStringIncludes(text, "type = ANY($1::text[])");
    assert.deepStrictEqual(values[0], ["com", "custom"]);
    assertStringIncludes(text, "ts @@ to_tsquery('simple', $");
  });

  it("dépassement de délai : SQLSTATE 57014 seulement", () => {
    assert.deepStrictEqual(isStatementTimeout({ code: "57014" }), true);
    assert.deepStrictEqual(isStatementTimeout({ code: "23505" }), false);
    assert.deepStrictEqual(isStatementTimeout(new Error("57014")), false);
    assert.deepStrictEqual(isStatementTimeout(null), false);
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
    assert.deepStrictEqual(FOLD_SINGLE.length, FOLD_SINGLE_TO.length);
  });

  it("codes acceptés : mêmes motifs que la validation de création", () => {
    for (const type of TERRITORY_TYPES) {
      assertStringIncludes(migration, CODE_BY_TYPE[type].source.replace(/^\^|\$$/g, ""));
    }
  });
});
