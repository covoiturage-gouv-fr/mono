import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { likeContains, likeEscape } from "./likeContains.ts";

describe("likeEscape", () => {
  it("échappe antislash, % et _ sans encadrer", () => {
    assert.deepStrictEqual(likeEscape("a\\b%c_d"), "a\\\\b\\%c\\_d");
  });

  it("laisse une chaîne normale inchangée", () => {
    assert.deepStrictEqual(likeEscape("Île de France"), "Île de France");
  });
});

describe("likeContains", () => {
  it("encadre une chaîne normale", () => {
    assert.deepStrictEqual(likeContains("covoit"), "%covoit%");
  });

  it("échappe le joker %", () => {
    assert.deepStrictEqual(likeContains("%"), "%\\%%");
  });

  it("échappe le joker _", () => {
    assert.deepStrictEqual(likeContains("a_b"), "%a\\_b%");
  });

  it("échappe l'antislash et le joker qui le suit", () => {
    assert.deepStrictEqual(likeContains("a\\%"), "%a\\\\\\%%");
  });

  it("garde les accents et les espaces", () => {
    assert.deepStrictEqual(likeContains("Île de France"), "%Île de France%");
  });

  it("chaîne vide : motif qui accepte tout", () => {
    assert.deepStrictEqual(likeContains(""), "%%");
  });
});
