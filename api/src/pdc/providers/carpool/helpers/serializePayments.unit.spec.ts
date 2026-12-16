import assert from "node:assert/strict";
import { it } from "node:test";
import { serializePayments } from "./serializePayments.ts";

it("serializePayments: absent or null payments -> SQL NULL", () => {
  assert.deepStrictEqual(serializePayments(null), null);
  assert.deepStrictEqual(serializePayments(undefined), null);
});

it("serializePayments: payments array -> JSON string", () => {
  assert.deepStrictEqual(serializePayments([]), "[]");
  assert.deepStrictEqual(
    serializePayments([{ index: 0, siret: "12345678901234", type: "cash", amount: 1 }]),
    '[{"index":0,"siret":"12345678901234","type":"cash","amount":1}]',
  );
});
