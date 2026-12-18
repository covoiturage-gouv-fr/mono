import process from "node:process";
import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, it } from "node:test";

const KEYS = [
  "PROCONNECT_REQUIRE_MFA",
  "PROCONNECT_CLIENT_ID",
  "PROCONNECT_CLIENT_SECRET",
  "PROCONNECT_BASE_URL",
  "APP_SESSION_SECRET",
  "APP_ENV",
  "PROCONNECT_ENABLED",
];

async function load(): Promise<{ require_mfa: boolean; enabled: boolean; base_url?: URL }> {
  return await import(`./proconnect.ts?${Math.random()}`);
}

describe("proconnect config, require_mfa", () => {
  beforeEach(() => {
    KEYS.forEach((k) => delete process.env[k]);
    process.env["PROCONNECT_CLIENT_ID"] = "id";
    process.env["PROCONNECT_CLIENT_SECRET"] = "secret";
    process.env["PROCONNECT_BASE_URL"] = "https://idp.example/api";
    process.env["APP_SESSION_SECRET"] = "s";
  });
  afterEach(() => KEYS.forEach((k) => delete process.env[k]));

  it("exigée par défaut", async () => {
    assert.equal((await load()).require_mfa, true);
  });

  it("désactivable explicitement par false", async () => {
    process.env["PROCONNECT_REQUIRE_MFA"] = "false";
    assert.equal((await load()).require_mfa, false);
  });

  it("true explicite", async () => {
    process.env["PROCONNECT_REQUIRE_MFA"] = "true";
    assert.equal((await load()).require_mfa, true);
  });
});

describe("proconnect config, shadow", () => {
  beforeEach(() => KEYS.forEach((k) => delete process.env[k]));
  afterEach(() => KEYS.forEach((k) => delete process.env[k]));

  it("sans variables en shadow : chargé, désactivé", async () => {
    process.env["APP_ENV"] = "shadow";
    const config = await load();
    assert.equal(config.enabled, false);
    assert.equal(config.base_url, undefined);
  });

  it("PROCONNECT_BASE_URL vide hors shadow : refus au chargement", async () => {
    process.env["APP_ENV"] = "production";
    process.env["PROCONNECT_CLIENT_ID"] = "id";
    process.env["PROCONNECT_CLIENT_SECRET"] = "secret";
    process.env["PROCONNECT_BASE_URL"] = "";
    await assert.rejects(load(), /Invalid URL/);
  });

  it("sans variables hors shadow : refus au chargement", async () => {
    process.env["APP_ENV"] = "production";
    await assert.rejects(load(), /PROCONNECT_BASE_URL/);
  });
});
