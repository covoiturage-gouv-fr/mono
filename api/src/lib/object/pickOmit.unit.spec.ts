import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { omit, pick } from "./index.ts";

describe("object:pick/omit", () => {
  const obj = { a: 1, b: "x", c: null, d: undefined };

  it("pick garde les clés demandées", () => {
    assertEquals(pick(obj, ["a", "c"]), { a: 1, c: null });
  });

  it("pick ignore les clés absentes et garde les valeurs undefined présentes", () => {
    assertEquals(pick(obj, ["d"]), { d: undefined });
    assertEquals(Object.keys(pick(obj, ["d"])), ["d"]);
    assertEquals(pick(obj as Record<string, unknown>, ["zz"]) as unknown, {});
    assertEquals(pick(obj, []), {});
  });

  it("omit retire les clés demandées", () => {
    assertEquals(omit(obj, ["a", "c"]), { b: "x", d: undefined });
    assertEquals(omit(obj, []), obj);
  });

  it("ne modifie pas l'objet source", () => {
    const src = { a: 1, b: 2 };
    omit(src, ["a"]);
    pick(src, ["a"]);
    assertEquals(src, { a: 1, b: 2 });
  });
});
