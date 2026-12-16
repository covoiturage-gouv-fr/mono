import assert from "node:assert/strict";
import { it } from "node:test";

import type { TerritoryCodeInterface } from "../../interfaces/index.ts";
import { StatelessContext } from "../entities/Context.ts";
import { generateCarpool } from "../tests/helpers.ts";
import { endsAt, startsAt } from "./position.ts";

function setup(start: TerritoryCodeInterface, end: TerritoryCodeInterface) {
  return StatelessContext.fromCarpool(1, generateCarpool({ start, end }));
}

it("should return false if start list is empty", async () => {
  const ctx = setup(
    { aom: "217500016", com: "91471", reg: "11", epci: "200056232" },
    { aom: "217500016", com: "91471", reg: "11", epci: "200056232" },
  );
  const res = startsAt(ctx, {});
  assert.deepStrictEqual(res, false);
});

it("should return false if starts not in list", async () => {
  const ctx = setup(
    { aom: "217500016", com: "91471", reg: "11", epci: "200056232" },
    { aom: "217500016", com: "91471", reg: "11", epci: "200056232" },
  );
  const res = startsAt(ctx, { com: ["91377"] });
  assert.deepStrictEqual(res, false);
});

it("should return true if starts in list", async () => {
  const ctx = setup(
    { aom: "217500016", com: "91471", reg: "11", epci: "200056232" },
    { aom: "217500016", com: "91471", reg: "11", epci: "200056232" },
  );
  const res = startsAt(ctx, { com: ["91471"] });
  assert.deepStrictEqual(res, true);
});

it("should return false if ends not in list", async () => {
  const ctx = setup(
    { aom: "217500016", com: "91471", reg: "11", epci: "200056232" },
    { aom: "217500016", com: "91471", reg: "11", epci: "200056232" },
  );
  const res = endsAt(ctx, { epci: ["999056233"] });
  assert.deepStrictEqual(res, false);
});

it("should return true if ends in list", async () => {
  const ctx = setup(
    { aom: "217500016", com: "91471", reg: "11", epci: "200056232" },
    { aom: "217500016", com: "91471", reg: "11", epci: "200056232" },
  );
  const res = endsAt(ctx, { epci: ["200056232"] });
  assert.deepStrictEqual(res, true);
});

it("should return false if a position has no territory", () => {
  const ctx = setup(
    { aom: "217500016", com: "91471", reg: "11", epci: "200056232" },
    null as unknown as TerritoryCodeInterface,
  );
  assert.deepStrictEqual(endsAt(ctx, { aom: ["217500016"] }), false);
  assert.deepStrictEqual(startsAt(ctx, { aom: ["217500016"] }), true);
});
