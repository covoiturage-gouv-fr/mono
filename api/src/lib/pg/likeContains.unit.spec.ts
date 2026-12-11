import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { likeContains, likeEscape } from "./likeContains.ts";

describe("likeEscape", () => {
  it("échappe antislash, % et _ sans encadrer", () => {
    assertEquals(likeEscape("a\\b%c_d"), "a\\\\b\\%c\\_d");
  });

  it("laisse une chaîne normale inchangée", () => {
    assertEquals(likeEscape("Île de France"), "Île de France");
  });
});

describe("likeContains", () => {
  it("encadre une chaîne normale", () => {
    assertEquals(likeContains("covoit"), "%covoit%");
  });

  it("échappe le joker %", () => {
    assertEquals(likeContains("%"), "%\\%%");
  });

  it("échappe le joker _", () => {
    assertEquals(likeContains("a_b"), "%a\\_b%");
  });

  it("échappe l'antislash et le joker qui le suit", () => {
    assertEquals(likeContains("a\\%"), "%a\\\\\\%%");
  });

  it("garde les accents et les espaces", () => {
    assertEquals(likeContains("Île de France"), "%Île de France%");
  });

  it("chaîne vide : motif qui accepte tout", () => {
    assertEquals(likeContains(""), "%%");
  });
});
