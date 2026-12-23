import { test } from "node:test";
import assert from "node:assert/strict";
import { CERTIFICATION_IDS, validate, validateField } from "../validation-public.js";

const valid = {
  name: "Camille Dupont",
  ministry: "Ministère de la Transition écologique",
  rank: "Cheffe de projet",
  workshare: "100",
  year: "2026",
  mobility: "no",
  mobility_date: "",
  days: "120",
  home_address: "1 rue de la Paix, 75002 Paris",
  work_address: "Tour Séquoia, 92055 La Défense",
  certifications: [...CERTIFICATION_IDS],
  location: "Paris",
};

test("les 8 déclarations sont checkbox_4 à checkbox_11", () => {
  assert.deepEqual(CERTIFICATION_IDS, Array.from({ length: 8 }, (_, i) => `checkbox_${i + 4}`));
});

test("valeurs valides", () => {
  assert.deepEqual(validate(valid), {});
});

const required = [
  ["name", "Les prénom et nom sont requis"],
  ["ministry", "L'employeur est requis"],
  ["rank", "Le poste est requis"],
  ["workshare", "La quotité est requise"],
  ["days", "Le nombre de jours est requis"],
  ["home_address", "L'adresse du domicile est requise"],
  ["work_address", "Le lieu de travail est requis"],
  ["location", "La commune de génération est requise"],
];

for (const [field, message] of required) {
  test(`${field} requis`, () => {
    assert.equal(validateField(field, ""), message);
    assert.equal(validateField(field, undefined), message);
  });
}

const maxima = [
  ["name", 51, "Les prénom et nom ne peuvent dépasser 51 caractères"],
  ["ministry", 120, "L'employeur ne peut dépasser 120 caractères"],
  ["rank", 51, "Le poste ne peut dépasser 51 caractères"],
  ["home_address", 256, "L'adresse ne peut dépasser 256 caractères"],
  ["work_address", 256, "Le lieu de travail ne peut dépasser 256 caractères"],
  ["location", 128, "La commune de génération ne peut dépasser 128 caractères"],
];

for (const [field, max, message] of maxima) {
  test(`${field} : ${max} caractères accepté, ${max + 1} refusé`, () => {
    assert.equal(validateField(field, "a".repeat(max)), null);
    assert.equal(validateField(field, "a".repeat(max + 1)), message);
  });
}

test("quotité : 3 caractères max, chiffres uniquement, longueur testée avant les chiffres", () => {
  assert.equal(validateField("workshare", "100"), null);
  assert.equal(validateField("workshare", "1000"), "La quotité ne peut dépasser 3 caractères");
  assert.equal(validateField("workshare", "8a"), "Ce champ n'accepte que les chiffres");
  assert.equal(validateField("workshare", "abcd"), "La quotité ne peut dépasser 3 caractères");
});

test("jours : 365 accepté, 366 refusé", () => {
  assert.equal(validateField("days", "365"), null);
  assert.equal(validateField("days", "366"), "Le nombre de jours ne peut dépasser 365");
  assert.equal(validateField("days", "0"), null);
});

test("jours : chiffres uniquement, 6 chiffres max", () => {
  assert.equal(validateField("days", "3j"), "Ce champ n'accepte que les chiffres");
  assert.equal(validateField("days", "-5"), "Ce champ n'accepte que les chiffres");
  assert.equal(validateField("days", "1000000"), "Ce champ n'accepte que les chiffres");
  assert.equal(validateField("days", "000365"), null);
});

test("date de mobilité : facultative sans mobilité, vide accepté", () => {
  assert.equal(validateField("mobility_date", "", { mobility: "no" }), null);
  assert.equal(validateField("mobility_date", undefined, { mobility: "no" }), null);
});

test("date de mobilité : requise si arrivée ou départ", () => {
  for (const mobility of ["in", "out"]) {
    assert.equal(validateField("mobility_date", "", { mobility }), "La date est requise");
    assert.equal(validateField("mobility_date", undefined, { mobility }), "La date est requise");
    assert.equal(validateField("mobility_date", "15/03/2026", { mobility }), null);
  }
});

test("date de mobilité : format JJ/MM/AAAA", () => {
  const format = "Format attendu : JJ/MM/AAAA";
  for (const value of ["1/3/2026", "15-03-2026", "15/03/26", "15/03/2026 ", " ", "abc"]) {
    assert.equal(validateField("mobility_date", value, { mobility: "in" }), format, value);
  }
});

test("date de mobilité : un reliquat est ignoré quand il n'y a pas de mobilité", () => {
  assert.equal(validateField("mobility_date", "abc", { mobility: "no" }), null);
  assert.deepEqual(validate({ ...valid, mobility_date: "abc" }), {});
});

test("validate : date requise remontée sur mobility_date", () => {
  assert.deepEqual(validate({ ...valid, mobility: "out" }), { mobility_date: "La date est requise" });
});

test("déclarations : toutes requises", () => {
  const message = "Vous devez certifier l'ensemble des déclarations";
  assert.equal(validateField("certifications", CERTIFICATION_IDS), null);
  assert.equal(validateField("certifications", CERTIFICATION_IDS.slice(1)), message);
  assert.equal(validateField("certifications", []), message);
  assert.equal(validateField("certifications", undefined), message);
});

test("validate remonte une erreur par champ invalide", () => {
  const errors = validate({ ...valid, name: "", days: "400", certifications: [] });
  assert.deepEqual(Object.keys(errors).sort(), ["certifications", "days", "name"]);
});

test("validate : champs absents (undefined)", () => {
  assert.equal(Object.keys(validate({ mobility: "no" })).length, 9);
});
