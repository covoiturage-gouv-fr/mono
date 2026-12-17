import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertInstanceOf } from "#/lib/test/assert.ts";
import * as s from "./index.ts";

// Messages repris tels quels dans les réponses 4xx (`${path} : ${message}`).
// deno-lint-ignore no-explicit-any -- Struct invariant : accepte tout schéma
const messages = (schema: s.Struct<any, any>, value: unknown) => {
  const [err] = s.validate(value, schema, { coerce: true });
  assertInstanceOf(err, s.StructError);
  return err.failures().map((f) => `${f.path} : ${f.message}`);
};

describe("superstruct : messages d'erreur", () => {
  const schema = s.object({
    id: s.number(),
    name: s.string(),
    tags: s.optional(s.array(s.enums(["a", "b"]))),
    nested: s.optional(s.object({ n: s.integer() })),
    when: s.optional(s.pattern(s.string(), /^\d{4}$/)),
  });

  it("type attendu", () => {
    assert.deepStrictEqual(messages(schema, { id: 1, name: 1 }), ["name : Expected a string, but received: 1"]);
  });

  it("clé requise manquante", () => {
    assert.deepStrictEqual(messages(schema, { id: 1 }), ["name : Expected a string, but received: undefined"]);
  });

  it("clé inconnue", () => {
    assert.deepStrictEqual(messages(schema, { id: 1, name: "a", extra: 1 }), [
      "extra : Expected a value of type `never`, but received: `1`",
    ]);
  });

  it("chemins imbriqués, enums, pattern", () => {
    assert.deepStrictEqual(messages(schema, { id: 1, name: "a", tags: ["a", "z"], nested: { n: 1.5 }, when: "x" }), [
      'tags,1 : Expected one of `"a","b"`, but received: "z"',
      "nested,n : Expected an integer, but received: 1.5",
      'when : Expected a string matching `/^\\d{4}$/` but received "x"',
    ]);
  });

  it("refine et union", () => {
    const refined = s.refine(s.string(), "short", (v) => v.length < 3 || "too long");
    assert.deepStrictEqual(messages(s.object({ v: refined }), { v: "abcd" }), ["v : too long"]);
    assert.deepStrictEqual(messages(s.object({ u: s.union([s.string(), s.number()]) }), { u: true }), [
      "u : Expected the value to satisfy a union of `string | number`, but received: true",
      "u : Expected a string, but received: true",
      "u : Expected a number, but received: true",
    ]);
  });

  it("coerce et defaulted", () => {
    const [err, data] = s.validate({}, s.object({ a: s.defaulted(s.number(), 3) }), { coerce: true });
    assert.deepStrictEqual(err, undefined);
    assert.deepStrictEqual(data, { a: 3 });
  });
});
