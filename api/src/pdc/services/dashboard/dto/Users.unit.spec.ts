import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { validate } from "@/lib/superstruct/index.ts";
import { CreateUser, UpdateUser } from "./Users.ts";

// Contrat du formulaire utilisateur du dashboard : ce que le front sérialise doit passer.
describe("dto/Users", () => {
  const failures = (payload: unknown, struct: typeof UpdateUser | typeof CreateUser): string[] => {
    const [err] = validate(payload, struct, { coerce: true });
    return err ? err.failures().map((f) => `${f.path.join(".")} : ${f.message}`) : [];
  };

  const base = {
    firstname: "Jean",
    lastname: "Dupont",
    email: "jean@example.com",
    role: "territory.admin",
    operator_id: null,
    territory_id: 7,
  };

  it("accepte les périmètres au format {territory_id, is_default}", () => {
    const scopes = [{ territory_id: 7, is_default: true }, { territory_id: 9, is_default: false }];
    assert.deepStrictEqual(failures({ ...base, scopes }, CreateUser), []);
    assert.deepStrictEqual(failures({ ...base, id: 42, scopes }, UpdateUser), []);
  });

  // scopes_count est une sortie de la liste, pas une entrée : le front ne doit pas la réémettre.
  it("refuse scopes_count, champ de sortie uniquement", () => {
    assert.deepStrictEqual(failures({ ...base, id: 42, scopes_count: 2 }, UpdateUser).length > 0, true);
  });

  it("refuse un périmètre sans territory_id", () => {
    assert.deepStrictEqual(failures({ ...base, scopes: [{ is_default: true }] }, CreateUser).length > 0, true);
  });

  it("refuse un login_siret qui n'a pas 14 chiffres", () => {
    assert.deepStrictEqual(failures({ ...base, login_siret: "1234" }, CreateUser).length > 0, true);
    assert.deepStrictEqual(failures({ ...base, login_siret: "123456789" }, CreateUser).length > 0, true);
  });

  it("accepte un login_siret de 14 chiffres, ou null", () => {
    assert.deepStrictEqual(failures({ ...base, login_siret: "12345678900012" }, CreateUser).length, 0);
    assert.deepStrictEqual(failures({ ...base, login_siret: null }, CreateUser).length, 0);
  });

  it("refuse les balises dans le nom et le prénom", () => {
    assert.deepStrictEqual(failures({ ...base, firstname: "<script>alert(1)</script>" }, CreateUser).length > 0, true);
    assert.deepStrictEqual(failures({ ...base, lastname: "Dupont <img onerror=x>" }, CreateUser).length > 0, true);
  });

  it("refuse un caractère de contrôle dans le nom", () => {
    assert.deepStrictEqual(failures({ ...base, lastname: "Dupont\u0000" }, CreateUser).length > 0, true);
  });

  it("accepte les accents, apostrophes et traits d'union", () => {
    assert.deepStrictEqual(failures({ ...base, firstname: "Jean-Élie", lastname: "O'Connor Œuf" }, CreateUser), []);
    assert.deepStrictEqual(
      failures({ ...base, firstname: "D’Artagnan", lastname: "Dr. Martin & fils" }, CreateUser),
      [],
    );
  });

  it("refuse un nom ou prénom qui commence par un signe", () => {
    for (const name of ["=Jean", "+Jean", "-Jean", "@Jean", " =Jean"]) {
      assert.deepStrictEqual(failures({ ...base, firstname: name }, CreateUser).length > 0, true);
      assert.deepStrictEqual(failures({ ...base, lastname: name }, CreateUser).length > 0, true);
    }
  });
});
