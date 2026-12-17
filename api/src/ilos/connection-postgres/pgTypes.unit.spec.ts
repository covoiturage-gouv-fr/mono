import { assertEquals } from "dep:assert";
import pg from "dep:pg";
import { describe, it } from "dep:testing-bdd";
import { pgTypeOverrides } from "./pgTypes.ts";

describe("pgTypeOverrides", () => {
  const types = pgTypeOverrides();
  const parse = (oid: number, value: string) => types.getTypeParser(oid)(value);

  it("decodes int8, int8[] and numeric as numbers", () => {
    assertEquals(parse(20, "9007199254740991"), 9007199254740991);
    assertEquals(parse(1016, "{1,2,NULL}"), [1, 2, null]);
    assertEquals(parse(1700, "12345678.90"), 12345678.9);
  });

  it("decodes date as midnight UTC", () => {
    assertEquals((parse(1082, "2024-03-05") as Date).toISOString(), "2024-03-05T00:00:00.000Z");
    assertEquals((parse(1182, "{2024-03-05}") as Date[]).map((d) => d.toISOString()), ["2024-03-05T00:00:00.000Z"]);
  });

  it("keeps date infinity as text", () => {
    assertEquals(parse(1082, "infinity"), "infinity");
  });

  it("keeps interval as text", () => {
    assertEquals(parse(1186, "1 day"), "1 day");
    assertEquals(parse(1187, '{"1 day","2 days"}'), ["1 day", "2 days"]);
  });

  it("leaves the other types and the global registry untouched", () => {
    assertEquals(parse(23, "7"), 7);
    assertEquals(parse(701, "1.5"), 1.5);
    assertEquals(parse(1231, "{1.5,2}"), [1.5, 2]);
    assertEquals(parse(3802, '{"a":1}'), { a: 1 });
    assertEquals(parse(16, "t"), true);
    assertEquals(pg.types.getTypeParser(20)("5"), "5");
  });
});
