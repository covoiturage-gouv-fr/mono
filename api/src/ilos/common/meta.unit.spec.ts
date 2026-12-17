import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { hasIlos, kernel, provider, readIlos } from "./meta.ts";

describe("ILOS static metadata", () => {
  it("reads each key from the nearest class declaring it", () => {
    class Parent {
      static readonly ilos = kernel({ config: "parent", children: ["a"] });
    }
    class Child extends Parent {
      static override readonly ilos = kernel({ children: ["b"] });
    }
    assert.deepStrictEqual(readIlos(Child, "config"), "parent");
    assert.deepStrictEqual(readIlos(Child, "children"), ["b"]);
    assert.deepStrictEqual(readIlos(Child, "missing"), undefined);
  });

  it("ignores keys inherited from Object.prototype", () => {
    class Plain {
      static readonly ilos = provider();
    }
    assert(!hasIlos(Plain, "toString"));
    assert.deepStrictEqual(readIlos(Plain, "constructor"), undefined);
  });
});
