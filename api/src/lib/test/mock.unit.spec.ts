import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { stub } from "./mock.ts";

describe("stub", () => {
  it("replaces the method without calling through, records calls", () => {
    const target = { greet: (name: string) => `hello ${name}` };
    const greet = stub(target, "greet");
    assert.equal(target.greet("a"), undefined);
    assert.deepStrictEqual(greet.calls.map((c) => c.args), [["a"]]);
    greet.restore();
    assert.equal(target.greet("a"), "hello a");
    assert.equal(greet.restored, true);
  });

  it("uses the given implementation", () => {
    const target = { n: () => 1 };
    using n = stub(target, "n", () => 2);
    assert.equal(target.n(), 2);
    assert.equal(n.calls[0].returned, 2);
  });

  it("restores on dispose, restore is idempotent", () => {
    const target = { n: () => 1 };
    {
      using n = stub(target, "n", () => 2);
      n.restore();
    }
    assert.equal(target.n(), 1);
  });
});
