import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { missingBrevoVars, requiresBrevo } from "./validate.ts";

const full = {
  apiKey: "k",
  templates: { welcome: 1, purgeWarning: 2, exportSuccess: 3, exportError: 4, exportSupport: 5 },
};

describe("missingBrevoVars", () => {
  it("rien de manquant quand tout est renseigné", () => {
    assert.deepStrictEqual(missingBrevoVars(full), []);
  });
  it("liste les noms de variables, jamais de valeur", () => {
    const missing = missingBrevoVars({ apiKey: "", templates: { ...full.templates, exportError: 0, welcome: 0 } });
    assert.deepStrictEqual(missing, ["BREVO_API_KEY", "BREVO_TEMPLATE_WELCOME", "BREVO_TEMPLATE_EXPORT_ERROR"]);
  });
});

describe("requiresBrevo", () => {
  it("production et démo, sur NODE_ENV ou APP_ENV", () => {
    assert.ok(requiresBrevo({ NODE_ENV: "production" }));
    assert.ok(requiresBrevo({ NODE_ENV: "test", APP_ENV: "demo" }));
    assert.ok(!requiresBrevo({ NODE_ENV: "test", APP_ENV: "local" }));
    assert.ok(!requiresBrevo({}));
  });
  it("jamais en shadow, même avec NODE_ENV=production", () => {
    assert.ok(!requiresBrevo({ NODE_ENV: "production", APP_ENV: "shadow" }));
  });
});
