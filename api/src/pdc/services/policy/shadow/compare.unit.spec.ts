import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { CSV_HEADER, dayWindows, diffIncentives, type IncentiveRow, toCsvLine } from "./compare.ts";

const row = (operator_journey_id: string, amount: number, status = "validated", policy_id = 1): IncentiveRow => ({
  policy_id,
  operator_id: 4,
  operator_journey_id,
  start_datetime: "2026-12-13T07:00:00+00:00",
  amount,
  status,
});

describe("diffIncentives", () => {
  it("rapproche sur (operator_id, operator_journey_id, policy_id) et classe les écarts", () => {
    const prod = [row("a", 100), row("b", 100), row("c", 100), row("d", 100), row("a", 50, "validated", 2)];
    const shadow = [
      row("a", 100),
      row("b", 120),
      row("c", 100, "pending"),
      row("e", 100),
      row("a", 50, "validated", 2),
    ];
    const { diffs, counts } = diffIncentives(prod, shadow);
    assert.deepStrictEqual(
      diffs.map((d) => [d.operator_journey_id, d.policy_id, d.diff_kind]),
      [["b", 1, "amount"], ["c", 1, "status"], ["d", 1, "missing_shadow"], ["e", 1, "missing_prod"]],
    );
    assert.deepStrictEqual(counts, {
      compared: 6,
      matched: 2,
      missing_prod: 1,
      missing_shadow: 1,
      amount: 1,
      status: 1,
    });
  });

  it("garde les deux valeurs sur la ligne d'écart", () => {
    const { diffs } = diffIncentives([row("b", 100)], [row("b", 120, "pending")]);
    assert.deepStrictEqual(diffs[0], {
      operator_id: 4,
      operator_journey_id: "b",
      policy_id: 1,
      start_datetime: "2026-12-13T07:00:00+00:00",
      prod_amount: 100,
      shadow_amount: 120,
      prod_status: "validated",
      shadow_status: "pending",
      diff_kind: "amount",
    });
  });
});

describe("CSV", () => {
  it("en-tête et échappement", () => {
    assert.deepStrictEqual(
      CSV_HEADER,
      "operator_id,operator_journey_id,policy_id,start_datetime,prod_amount,shadow_amount,prod_status,shadow_status,diff_kind",
    );
    const { diffs } = diffIncentives([row('x,"y"', 1)], []);
    assert.deepStrictEqual(
      toCsvLine(diffs[0]),
      '4,"x,""y""",1,2026-12-13T07:00:00+00:00,1,,validated,,missing_shadow',
    );
  });
});

describe("dayWindows", () => {
  it("découpe [from, to) par jour UTC", () => {
    assert.deepStrictEqual(dayWindows("2026-12-12T10:00:00.000Z", "2026-12-14T00:00:00.000Z"), [
      ["2026-12-12T10:00:00.000Z", "2026-12-13T10:00:00.000Z"],
      ["2026-12-13T10:00:00.000Z", "2026-12-14T00:00:00.000Z"],
    ]);
  });
  it("refuse une fenêtre vide", () => {
    assertThrows(() => dayWindows("2026-12-14T00:00:00.000Z", "2026-12-14T00:00:00.000Z"), Error, "--to");
  });
});

describe("CSV, injection de formule", () => {
  it("préfixe d'une apostrophe les textes commençant par = + - @ tabulation ou CR", () => {
    for (const id of ["=1+1", "+cmd", "-2", "@SUM(A1)", "\tx", "\rx"]) {
      const { diffs } = diffIncentives([row(id, 1)], []);
      assert.deepStrictEqual(toCsvLine(diffs[0]).split(",")[1].replace(/^"|"$/g, "").slice(0, 1), "'", id);
    }
  });
  it("laisse les nombres et les textes ordinaires", () => {
    const { diffs } = diffIncentives([{ ...row("ok-1", -5) }], []);
    assert.deepStrictEqual(toCsvLine(diffs[0]), "4,ok-1,1,2026-12-13T07:00:00+00:00,-5,,validated,,missing_shadow");
  });
});
