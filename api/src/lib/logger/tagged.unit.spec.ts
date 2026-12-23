import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { formatTaggedLine } from "./tagged.ts";

describe("formatTaggedLine", () => {
  it("écrit préfixe, étape puis clé=valeur, sans les valeurs absentes", () => {
    assert.deepStrictEqual(
      formatTaggedLine("[http]", "error", { status: 401, error: "UnauthorizedException", path: undefined }),
      "[http] error status=401 error=UnauthorizedException",
    );
  });

  it("neutralise espaces, retours à la ligne et = dans les valeurs", () => {
    assert.deepStrictEqual(formatTaggedLine("[x]", "y", { error: "a b\nfake=1" }), "[x] y error=a_b_fake_1");
  });

  it("coupe les valeurs à 64 caractères", () => {
    assert.deepStrictEqual(formatTaggedLine("[x]", "y", { error: "a".repeat(100) }), `[x] y error=${"a".repeat(64)}`);
  });

  it("relève la limite sur demande", () => {
    assert.deepStrictEqual(
      formatTaggedLine("[x]", "y", { error: "a".repeat(100) }, { maxLength: 80 }),
      `[x] y error=${"a".repeat(80)}`,
    );
  });

  it("refuse @ sauf demande explicite", () => {
    assert.deepStrictEqual(formatTaggedLine("[x]", "y", { email: "j***@idfm.fr" }), "[x] y email=j***_idfm.fr");
    assert.deepStrictEqual(
      formatTaggedLine("[x]", "y", { email: "j***@idfm.fr" }, { allowAt: true }),
      "[x] y email=j***@idfm.fr",
    );
  });
});
