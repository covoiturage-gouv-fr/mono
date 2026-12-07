import { assertEquals } from "dep:assert";
import { it } from "dep:testing-bdd";
import { serializePayments } from "./serializePayments.ts";

it("serializePayments: absent or null payments -> SQL NULL", () => {
  assertEquals(serializePayments(null), null);
  assertEquals(serializePayments(undefined), null);
});

it("serializePayments: payments array -> JSON string", () => {
  assertEquals(serializePayments([]), "[]");
  assertEquals(
    serializePayments([{ index: 0, siret: "12345678901234", type: "cash", amount: 1 }]),
    '[{"index":0,"siret":"12345678901234","type":"cash","amount":1}]',
  );
});
