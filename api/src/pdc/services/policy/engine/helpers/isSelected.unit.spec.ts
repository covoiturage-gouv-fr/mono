import assert from "node:assert/strict";
import { it } from "node:test";

import type { TerritoryCodeInterface } from "../../interfaces/index.ts";
import { isSelected } from "./isSelected.ts";

it("should return true if code is selected", () => {
  assert.deepStrictEqual(isSelected({ aom: "217500016" } as TerritoryCodeInterface, { aom: ["217500016"] }), true);
});

it("should return false if code is not selected", () => {
  assert.deepStrictEqual(isSelected({ aom: "217500016" } as TerritoryCodeInterface, { aom: ["200053791"] }), false);
});

it("should return false if there is no territory", () => {
  assert.deepStrictEqual(isSelected(null as unknown as TerritoryCodeInterface, { aom: ["217500016"] }), false);
});
