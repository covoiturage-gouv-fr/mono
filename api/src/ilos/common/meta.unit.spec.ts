import { assert, assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { hasIlos, kernel, provider, readIlos } from "./meta.ts";

describe("ILOS static metadata", () => {
  it("reads each key from the nearest class declaring it", () => {
    class Parent {
      static readonly ilos = kernel({ config: "parent", children: ["a"] });
    }
    class Child extends Parent {
      static override readonly ilos = kernel({ children: ["b"] });
    }
    assertEquals(readIlos(Child, "config"), "parent");
    assertEquals(readIlos(Child, "children"), ["b"]);
    assertEquals(readIlos(Child, "missing"), undefined);
  });

  it("ignores keys inherited from Object.prototype", () => {
    class Plain {
      static readonly ilos = provider();
    }
    assert(!hasIlos(Plain, "toString"));
    assertEquals(readIlos(Plain, "constructor"), undefined);
  });
});
