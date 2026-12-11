import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { validate } from "@/lib/superstruct/index.ts";
import { CreateCredentialsParams } from "./Credentials.ts";

const label = (v: unknown) => validate({ operator_id: 1, label: v }, CreateCredentialsParams, { coerce: true });

describe("CreateCredentialsParams.label", () => {
  it("is optional", () => {
    assertEquals(validate({ operator_id: 1 }, CreateCredentialsParams, { coerce: true })[0], undefined);
  });

  it("is trimmed", () => assertEquals(label("  Prod ")[1]?.label, "Prod"));

  it("becomes null when empty or blank", () => {
    assertEquals(label("")[1]?.label, null);
    assertEquals(label("   ")[1]?.label, null);
  });

  it("accepts 100 characters and rejects 101", () => {
    assertEquals(label("a".repeat(100))[0], undefined);
    assertEquals(label("a".repeat(101))[0] === undefined, false);
  });

  it("rejects a non-string", () => assertEquals(label(42)[0] === undefined, false));

  it("rejects control and bidi characters", () => {
    for (const c of ["\u0000", "\n", "\u007F", "‮", "⁦"]) {
      assertEquals(label(`a${c}b`)[0] === undefined, false, JSON.stringify(c));
    }
    assertEquals(label("Clé « prod » — 2026")[0], undefined);
  });
});
