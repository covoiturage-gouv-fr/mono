import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { loginErrorCode } from "./loginError.ts";
import { MfaRequiredError } from "./providers/ProConnectOIDCProvider.ts";

describe("loginErrorCode", () => {
  it("renvoie mfa_required pour un refus MFA", () => {
    assert.deepStrictEqual(loginErrorCode(new MfaRequiredError("x", "eidas1")), "mfa_required");
  });

  it("reconnaît un refus MFA par son nom si le module est résolu deux fois", () => {
    const e = new Error("x");
    e.name = "MfaRequiredError";
    assert.deepStrictEqual(loginErrorCode(e), "mfa_required");
  });

  it("renvoie login_failed pour toute autre erreur", () => {
    assert.deepStrictEqual(loginErrorCode(new Error("state mismatch")), "login_failed");
    assert.deepStrictEqual(loginErrorCode("boom"), "login_failed");
    assert.deepStrictEqual(loginErrorCode(undefined), "login_failed");
  });
});
