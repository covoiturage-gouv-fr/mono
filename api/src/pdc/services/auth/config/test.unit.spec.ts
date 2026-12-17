import process from "node:process";
import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { EnvNotFoundException } from "#/lib/env/index.ts";
import { accounts } from "./test.ts";

const KEYS = [
  "APIE2E_AUTH_ADMIN_EMAIL",
  "APIE2E_AUTH_ADMIN_PASSWORD",
  "APIE2E_AUTH_OPERATOR_EMAIL",
  "APIE2E_AUTH_OPERATOR_PASSWORD",
  "APIE2E_AUTH_TERRITORY_EMAIL",
  "APIE2E_AUTH_TERRITORY_PASSWORD",
  "APIE2E_AUTH_MULTI_EMAIL",
  "APIE2E_AUTH_MULTI_PASSWORD",
];

describe("auth test config", () => {
  // Nettoyage avant ET après : la stack de test exporte ces variables dans l'environnement.
  beforeEach(() => KEYS.forEach((k) => delete process.env[k]));
  afterEach(() => KEYS.forEach((k) => delete process.env[k]));

  function setRequired() {
    process.env["APIE2E_AUTH_ADMIN_EMAIL"] = "a@x.test";
    process.env["APIE2E_AUTH_ADMIN_PASSWORD"] = "pa";
    process.env["APIE2E_AUTH_OPERATOR_EMAIL"] = "o@x.test";
    process.env["APIE2E_AUTH_OPERATOR_PASSWORD"] = "po";
    process.env["APIE2E_AUTH_TERRITORY_EMAIL"] = "t@x.test";
    process.env["APIE2E_AUTH_TERRITORY_PASSWORD"] = "pt";
  }

  it("accounts() throws when a variable is missing", () => {
    assertThrows(() => accounts(), EnvNotFoundException);
  });

  it("accounts() builds the map from env", () => {
    setRequired();
    const map = accounts();
    assert.deepStrictEqual(map.get("a@x.test"), "pa");
    assert.deepStrictEqual(map.get("o@x.test"), "po");
    assert.deepStrictEqual(map.get("t@x.test"), "pt");
    assert.deepStrictEqual(map.size, 3);
  });

  it("accounts() ajoute le compte multi-périmètre quand il est configuré", () => {
    setRequired();
    process.env["APIE2E_AUTH_MULTI_EMAIL"] = "m@x.test";
    process.env["APIE2E_AUTH_MULTI_PASSWORD"] = "pm";
    const map = accounts();
    assert.deepStrictEqual(map.get("m@x.test"), "pm");
    assert.deepStrictEqual(map.size, 4);
  });

  it("accounts() ignore un compte multi-périmètre incomplet", () => {
    setRequired();
    process.env["APIE2E_AUTH_MULTI_EMAIL"] = "m@x.test";
    assert.deepStrictEqual(accounts().size, 3);
  });
});
