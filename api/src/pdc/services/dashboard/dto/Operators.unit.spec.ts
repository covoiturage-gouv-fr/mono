import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { is, type Struct, validate } from "@/lib/superstruct/index.ts";
import { CreateOperator, UpdateOperator } from "./Operators.ts";

describe("Operators DTO", () => {
  const failures = <T, S>(payload: unknown, struct: Struct<T, S>): string[] => {
    const [err] = validate(payload, struct, { coerce: true });
    return err ? err.failures().map((f) => `${f.path.join(".")} : ${f.message}`) : [];
  };

  const siret = "12345678901234";

  it("accepts a 14-digit SIRET", () => {
    assertEquals(is({ name: "Op", siret: "89248032800012" }, CreateOperator), true);
    assertEquals(is({ id: 1, name: "Op", siret: "89248032800012" }, UpdateOperator), true);
  });

  it("refuses the all-zero SIRET", () => {
    assertEquals(is({ name: "Op", siret: "00000000000000" }, CreateOperator), false);
    assertEquals(is({ id: 1, name: "Op", siret: "00000000000000" }, UpdateOperator), false);
  });

  it("accepte un nom d'opérateur courant", () => {
    for (const name of ["Karos", "Blablacar Daily & Co.", "L’Opérateur d'Île-de-France, 2", "Covoit-IDFM"]) {
      assertEquals(failures({ name, siret }, CreateOperator), []);
      assertEquals(failures({ id: 1, name, siret }, UpdateOperator), []);
    }
  });

  it("refuse un nom qui commence par un signe", () => {
    for (const name of ["=Karos", "+Karos", "-Karos", "@Karos", "  =Karos"]) {
      assertEquals(failures({ name, siret }, CreateOperator).length > 0, true);
      assertEquals(failures({ id: 1, name, siret }, UpdateOperator).length > 0, true);
    }
  });

  it("refuse un nom contenant une balise", () => {
    assertEquals(failures({ name: "<b>Karos</b>", siret }, CreateOperator).length > 0, true);
  });
});
