import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertInstanceOf, assertObjectMatch, assertRejects, assertStringIncludes, assertThrows } from "./assert.ts";

class Boom extends Error {}

describe("assertThrows", () => {
  it("returns the thrown error", () => {
    const error = assertThrows(() => {
      throw new Boom("kaboom");
    }, Boom);
    assert.ok(error instanceof Boom);
  });

  it("checks that the message includes the fragment", () => {
    assertThrows(
      () => {
        throw new Error("a long kaboom message");
      },
      Error,
      "kaboom",
    );
    assert.throws(() =>
      assertThrows(
        () => {
          throw new Error("other");
        },
        Error,
        "kaboom",
      )
    );
  });

  it("rejects a wrong class and a missing throw", () => {
    assert.throws(() =>
      assertThrows(() => {
        throw new Error("x");
      }, Boom)
    );
    assert.throws(() => assertThrows(() => {}));
  });

  it("accepts any throw without a class", () => {
    assertThrows(() => {
      throw "plain string";
    });
  });
});

describe("assertRejects", () => {
  it("returns the rejection", async () => {
    const error = await assertRejects(() => Promise.reject(new Boom("kaboom")), Boom, "boom");
    assert.equal(error.message, "kaboom");
  });

  it("fails on a resolved promise", async () => {
    await assert.rejects(() => assertRejects(() => Promise.resolve(1)));
  });

  it("fails when the function throws synchronously", async () => {
    await assert.rejects(() =>
      assertRejects(
        (() => {
          throw new Error("sync");
        }) as () => Promise<void>,
      )
    );
  });

  it("fails on a wrong class or message", async () => {
    await assert.rejects(() => assertRejects(() => Promise.reject(new Error("x")), Boom));
    await assert.rejects(() => assertRejects(() => Promise.reject(new Error("x")), Error, "y"));
  });

  it("takes a string 2nd argument as the failure message", async () => {
    await assert.rejects(() => assertRejects(() => Promise.resolve(), "custom message"), /custom message/);
  });
});

describe("assertStringIncludes", () => {
  it("matches a fragment", () => {
    assertStringIncludes("hello world", "lo w");
    assert.throws(() => assertStringIncludes("hello", "x"));
  });
});

describe("assertInstanceOf", () => {
  it("narrows and fails", () => {
    assertInstanceOf(new Boom(), Error);
    assert.throws(() => assertInstanceOf({}, Error));
  });
});

describe("assertObjectMatch", () => {
  it("accepts a subset, nested", () => {
    assertObjectMatch({ a: 1, b: { c: 2, d: 3 }, e: [{ f: 1, g: 2 }] }, { b: { c: 2 }, e: [{ f: 1 }] });
  });

  it("fails on a differing value", () => {
    assert.throws(() => assertObjectMatch({ a: 1, b: { c: 2 } }, { b: { c: 3 } }), assert.AssertionError);
  });

  it("fails when an expected key is missing", () => {
    assert.throws(() => assertObjectMatch({ a: 1 }, { a: 1, b: 2 }));
  });

  it("fails on an array shorter than expected, accepts a longer one", () => {
    assert.throws(() => assertObjectMatch({ a: [1] }, { a: [1, 2] }));
    assertObjectMatch({ a: [1, 2, 3] }, { a: [1, 2] });
  });

  it("compares Date, RegExp, Map and Set", () => {
    const date = new Date(0);
    assertObjectMatch({ d: date, r: /x/, m: new Map([["k", { a: 1, b: 2 }]]), s: new Set([1, 2]) }, {
      d: new Date(0),
      r: /x/,
      m: new Map([["k", { a: 1 }]]),
      s: new Set([1, 2]),
    });
    assert.throws(() => assertObjectMatch({ d: date }, { d: new Date(1) }));
  });
});
