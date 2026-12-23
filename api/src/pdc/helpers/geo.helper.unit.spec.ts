import assert from "node:assert/strict";
import { it } from "node:test";
import { getTzFromLon } from "./geo.helper.ts";

it("getTzFromLong", () => {
  assert.deepStrictEqual(getTzFromLon(2.3522), "Europe/Paris");
  assert.deepStrictEqual(getTzFromLon(-61.551), "America/Guadeloupe");
  assert.deepStrictEqual(getTzFromLon(55.523), "Indian/Reunion");
});
