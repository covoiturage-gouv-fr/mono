import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { FAKE_GEO_YEAR, fakeGeoRows, readSeedGeo } from "./geo.ts";

describe("fake / geo", () => {
  const rows = fakeGeoRows(readSeedGeo());

  it("moves the seed communes to the fake millesime", () => {
    assert.deepStrictEqual(rows.length, 17);
    assert(rows.every((r) => r.year === FAKE_GEO_YEAR));
    assert.deepStrictEqual(new Set(rows.map((r) => r.id)).size, rows.length);
    assert(rows.every((r) => r.id > 1_000_000));
  });

  it("uses the current SIREN of the Île-de-France AOM", () => {
    const orsay = rows.find((r) => r.arr === "91471");
    assert.deepStrictEqual(orsay?.aom, "287500078");
    assert.deepStrictEqual(orsay?.epci, "200056232");
    assert(!rows.some((r) => r.aom === "217500016"));
    assert.deepStrictEqual(rows.find((r) => r.arr === "69381")?.aom, "256900994");
  });

  it("keeps empty values as null", () => {
    const belgium = rows.find((r) => r.arr === "99131");
    assert.deepStrictEqual(belgium?.epci, null);
    assert.deepStrictEqual(belgium?.country, "99131");
  });

  it("refuses a malformed line", () => {
    assertThrows(() => fakeGeoRows("1,2,3\n"), Error, "23 colonnes");
  });
});
