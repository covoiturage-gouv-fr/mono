import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { adversarialStrings, elapsed, fromSchema, leaksInternals, mutate, prototypeSnapshot, Rng } from "./fuzz.ts";

describe("harnais de fuzz", () => {
  it("Rng est déterministe pour une graine donnée", () => {
    const a = new Rng(42);
    const b = new Rng(42);
    assert.deepStrictEqual([a.next(), a.int(0, 9), a.bool()], [b.next(), b.int(0, 9), b.bool()]);
  });

  it("fromSchema produit une valeur du type attendu", () => {
    const rng = new Rng(1);
    const v = fromSchema(rng, {
      type: "object",
      required: ["n", "s"],
      properties: { n: { type: "integer", minimum: 3, maximum: 5 }, s: { type: "string", pattern: "^[0-9]{9}$" } },
    }, () => ({})) as { n: number; s: string };
    assert(v.n >= 3 && v.n <= 5);
    assert.match(v.s, /^[0-9]{9}$/);
  });

  it("mutate ne lève pas et ne pollue pas les prototypes", () => {
    const rng = new Rng(7);
    const before = prototypeSnapshot();
    for (let i = 0; i < 500; i++) mutate(rng, { a: [1, { b: "x" }], c: null });
    assert.deepStrictEqual(prototypeSnapshot(), before);
  });

  it("mutate reste loin de la limite de pile des sérialisations natives", () => {
    const depth = (v: unknown): number => {
      let max = 0;
      const stack: [unknown, number][] = [[v, 0]];
      while (stack.length) {
        const [node, d] = stack.pop()!;
        max = Math.max(max, d);
        if (node && typeof node === "object") { for (const c of Object.values(node)) stack.push([c, d + 1]); }
      }
      return max;
    };
    const rng = new Rng(11);
    for (let i = 0; i < 500; i++) {
      const v = mutate(rng, mutate(rng, { a: { b: [1] } }));
      assert(depth(v) < 1_000, `profondeur ${depth(v)}`);
    }
  });

  it("les chaînes adverses révèlent un motif à retour arrière exponentiel", () => {
    const re = /^(a+)+$/;
    const slowest = Math.max(...adversarialStrings(re.source, 22).map((s) => elapsed(() => re.test(s))[1]));
    assert(slowest > 20, `${slowest} ms`);
  });

  it("leaksInternals repère trace de pile et chemins", () => {
    assert(leaksInternals("Error: x\n    at f (file:///app/src/a.ts:1:2)"));
    assert(!leaksInternals('/start: must match format "date-time"'));
  });
});
