import { test } from "node:test";
import assert from "node:assert/strict";
import { validateField, validate } from "../validation.js";
import { certFilename, pad2 } from "../helpers.js";

const valid = {
  name: "Camille Dupont",
  address: "1 rue de la Paix, 75002 Paris",
  employer: "ACME",
  workshare: "100",
  distance: "",
  days: "",
  location: "Paris",
};

test("valeurs valides sans champs facultatifs", () => {
  assert.deepEqual(validate(valid), {});
});

test("valeurs valides avec champs facultatifs", () => {
  assert.deepEqual(validate({ ...valid, distance: "12", days: "200" }), {});
});

test("champs facultatifs absents (undefined)", () => {
  const { distance, days, ...rest } = valid;
  assert.deepEqual(validate(rest), {});
});

const required = [
  ["name", "Le prénom est requis"],
  ["address", "L'adresse du domicile est requise"],
  ["employer", "Le nom de l'employeur est requis"],
  ["workshare", "La quotité est requise"],
  ["location", "La commune est requise"],
];

for (const [field, message] of required) {
  test(`${field} requis`, () => {
    assert.equal(validateField(field, ""), message);
    assert.equal(validateField(field, undefined), message);
  });
}

const maxima = [
  ["name", 128, "Le prénom ne peut dépasser 128 caractères"],
  ["address", 256, "L'adresse ne peut dépasser 256 caractères"],
  ["employer", 255, "Le nom de l'employeur ne peut dépasser 255 caractères"],
  ["location", 128, "La commune ne peut dépasser 128 caractères"],
];

for (const [field, max, message] of maxima) {
  test(`${field} : ${max} caractères accepté, ${max + 1} refusé`, () => {
    assert.equal(validateField(field, "a".repeat(max)), null);
    assert.equal(validateField(field, "a".repeat(max + 1)), message);
  });
}

test("quotité : 3 caractères max", () => {
  assert.equal(validateField("workshare", "100"), null);
  assert.equal(validateField("workshare", "1000"), "La quotité ne peut dépasser 3 caractères");
});

test("quotité : chiffres uniquement", () => {
  assert.equal(validateField("workshare", "8a"), "Ce champ n'accepte que les chiffres");
  assert.equal(validateField("workshare", "5,5"), "Ce champ n'accepte que les chiffres");
});

test("quotité : la longueur est testée avant les chiffres", () => {
  assert.equal(validateField("workshare", "abcd"), "La quotité ne peut dépasser 3 caractères");
});

test("distance : 100000 accepté, 100001 refusé", () => {
  assert.equal(validateField("distance", "100000"), null);
  assert.equal(validateField("distance", "100001"), "La distance ne peut dépasser 100000 km");
});

test("distance : vide, zéro et non-chiffres", () => {
  assert.equal(validateField("distance", ""), null);
  assert.equal(validateField("distance", undefined), null);
  assert.equal(validateField("distance", "0"), null);
  assert.equal(validateField("distance", "12km"), "Ce champ n'accepte que les chiffres");
  assert.equal(validateField("distance", "-5"), "Ce champ n'accepte que les chiffres");
});

test("distance : plus de 6 chiffres refusé par la règle des chiffres", () => {
  assert.equal(validateField("distance", "1000000"), "Ce champ n'accepte que les chiffres");
});

test("jours : 365 accepté, 366 refusé", () => {
  assert.equal(validateField("days", "365"), null);
  assert.equal(validateField("days", "366"), "Le nombre de jours ne peut dépasser 365");
});

test("jours : vide et non-chiffres", () => {
  assert.equal(validateField("days", ""), null);
  assert.equal(validateField("days", undefined), null);
  assert.equal(validateField("days", "3j"), "Ce champ n'accepte que les chiffres");
});

test("validate remonte une erreur par champ invalide", () => {
  const errors = validate({ ...valid, name: "", days: "400" });
  assert.deepEqual(Object.keys(errors).sort(), ["days", "name"]);
});

test("pad2 complète sur deux chiffres", () => {
  assert.equal(pad2(5), "05");
  assert.equal(pad2(12), "12");
});

test("certFilename : minuscules, sans espaces ni ponctuation, accents conservés", () => {
  const name = certFilename("  Éloïse Dupont-Martin ");
  assert.match(name, /^attestation-éloïsedupontmartin-\d+\.pdf$/);
});
