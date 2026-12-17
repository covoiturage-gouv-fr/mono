import assert from "node:assert/strict";
import { describe, it } from "node:test";
import pg from "dep:pg";
import { pgTypeOverrides } from "./pgTypes.ts";

describe("pgTypeOverrides", () => {
  const types = pgTypeOverrides();
  const parse = (oid: number, value: string) => types.getTypeParser(oid)(value);

  it("decodes int8, int8[] and numeric as numbers", () => {
    assert.deepStrictEqual(parse(20, "9007199254740991"), 9007199254740991);
    assert.deepStrictEqual(parse(1016, "{1,2,NULL}"), [1, 2, null]);
    assert.deepStrictEqual(parse(1700, "12345678.90"), 12345678.9);
  });

  it("decodes date as midnight UTC", () => {
    assert.deepStrictEqual((parse(1082, "2024-03-05") as Date).toISOString(), "2024-03-05T00:00:00.000Z");
    assert.deepStrictEqual((parse(1182, "{2024-03-05}") as Date[]).map((d) => d.toISOString()), [
      "2024-03-05T00:00:00.000Z",
    ]);
  });

  it("keeps date infinity as text", () => {
    assert.deepStrictEqual(parse(1082, "infinity"), "infinity");
  });

  it("keeps interval as text", () => {
    assert.deepStrictEqual(parse(1186, "1 day"), "1 day");
    assert.deepStrictEqual(parse(1187, '{"1 day","2 days"}'), ["1 day", "2 days"]);
  });

  it("leaves the other types and the global registry untouched", () => {
    assert.deepStrictEqual(parse(23, "7"), 7);
    assert.deepStrictEqual(parse(701, "1.5"), 1.5);
    assert.deepStrictEqual(parse(1231, "{1.5,2}"), [1.5, 2]);
    assert.deepStrictEqual(parse(3802, '{"a":1}'), { a: 1 });
    assert.deepStrictEqual(parse(16, "t"), true);
    assert.deepStrictEqual(pg.types.getTypeParser(20)("5"), "5");
  });
});
