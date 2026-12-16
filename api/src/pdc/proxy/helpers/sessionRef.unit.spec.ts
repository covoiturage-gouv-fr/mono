import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { sessionRef } from "./sessionRef.ts";

describe("sessionRef", () => {
  const sid = "Zx8kQf2yTn3VbL0pWm4RsJ7dHc1GaE9u";

  it("donne une empreinte courte et stable", async () => {
    const ref = await sessionRef(sid);
    assert.match(ref!, /^[0-9a-f]{8}$/);
    assert.deepStrictEqual(await sessionRef(sid), ref);
  });

  it("ne contient pas l'identifiant de session", async () => {
    const ref = await sessionRef(sid);
    assert.deepStrictEqual(sid.includes(ref!), false);
    assert.notDeepStrictEqual(await sessionRef(`${sid}x`), ref);
  });

  it("ne renvoie rien sans session", async () => {
    assert.deepStrictEqual(await sessionRef(undefined), undefined);
    assert.deepStrictEqual(await sessionRef(""), undefined);
  });
});
