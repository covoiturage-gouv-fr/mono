import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { is, type Struct, validate } from "#/lib/superstruct/index.ts";
import { CreateOperator, UpdateOperator } from "./Operators.ts";

describe("Operators DTO", () => {
  const failures = <T, S>(payload: unknown, struct: Struct<T, S>): string[] => {
    const [err] = validate(payload, struct, { coerce: true });
    return err ? err.failures().map((f) => `${f.path.join(".")} : ${f.message}`) : [];
  };

  const siret = "12345678901234";

  it("accepts a 14-digit SIRET", () => {
    assert.deepStrictEqual(is({ name: "Op", siret: "89248032800012" }, CreateOperator), true);
    assert.deepStrictEqual(is({ id: 1, name: "Op", siret: "89248032800012" }, UpdateOperator), true);
  });

  it("refuses the all-zero SIRET", () => {
    assert.deepStrictEqual(is({ name: "Op", siret: "00000000000000" }, CreateOperator), false);
    assert.deepStrictEqual(is({ id: 1, name: "Op", siret: "00000000000000" }, UpdateOperator), false);
  });

  it("accepte un nom d'opérateur courant", () => {
    for (const name of ["Karos", "Blablacar Daily & Co.", "L’Opérateur d'Île-de-France, 2", "Covoit-IDFM"]) {
      assert.deepStrictEqual(failures({ name, siret }, CreateOperator), []);
      assert.deepStrictEqual(failures({ id: 1, name, siret }, UpdateOperator), []);
    }
  });

  it("refuse un nom qui commence par un signe", () => {
    for (const name of ["=Karos", "+Karos", "-Karos", "@Karos", "  =Karos"]) {
      assert.deepStrictEqual(failures({ name, siret }, CreateOperator).length > 0, true);
      assert.deepStrictEqual(failures({ id: 1, name, siret }, UpdateOperator).length > 0, true);
    }
  });

  it("refuse un nom contenant une balise", () => {
    assert.deepStrictEqual(failures({ name: "<b>Karos</b>", siret }, CreateOperator).length > 0, true);
  });
});
