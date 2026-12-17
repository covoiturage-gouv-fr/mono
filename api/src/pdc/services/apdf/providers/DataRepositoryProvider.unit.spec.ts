import assert from "node:assert/strict";
import { describe, it } from "node:test";
import type { UnboundedSlices } from "../../policy/contracts/common/interfaces/Slices.ts";
import { sliceFilters } from "./DataRepositoryProvider.ts";

describe("APDF : filtres SQL des tranches", () => {
  it("insère les bornes numériques", () => {
    const sql = sliceFilters([{ start: 0, end: 2000 }, { start: 2000 }] as UnboundedSlices);
    assert.match(sql, /distance >= 0 and distance < 2000/);
    assert.match(sql, /2000 as slice_1_start,\s+'Infinity' as slice_1_end/);
  });

  it("aucune tranche : chaîne vide", () => {
    assert.equal(sliceFilters([]), "");
  });

  for (const bad of ["1; drop table x", "", null, NaN, Infinity, {}]) {
    it(`refuse la borne ${JSON.stringify(bad)}`, () => {
      const slices = [{ start: 0, end: bad }, { start: 5000 }] as unknown as UnboundedSlices;
      if (bad !== null) assert.throws(() => sliceFilters(slices), /slice bound/);
      assert.throws(() => sliceFilters([{ start: bad }] as unknown as UnboundedSlices), /slice bound/);
    });
  }
});
