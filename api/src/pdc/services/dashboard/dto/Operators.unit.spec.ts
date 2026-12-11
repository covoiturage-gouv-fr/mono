import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { is } from "@/lib/superstruct/index.ts";
import { CreateOperator, UpdateOperator } from "./Operators.ts";

describe("Operators DTO", () => {
  it("accepts a 14-digit SIRET", () => {
    assertEquals(is({ name: "Op", siret: "89248032800012" }, CreateOperator), true);
    assertEquals(is({ id: 1, name: "Op", siret: "89248032800012" }, UpdateOperator), true);
  });

  it("refuses the all-zero SIRET", () => {
    assertEquals(is({ name: "Op", siret: "00000000000000" }, CreateOperator), false);
    assertEquals(is({ id: 1, name: "Op", siret: "00000000000000" }, UpdateOperator), false);
  });
});
