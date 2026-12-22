import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { describe, it, mock } from "node:test";
import { logger } from "#/lib/logger/index.ts";
import { parseKeyring } from "#/lib/crypto/keyring.ts";
import { assessStoredVersions, PersonalDataProvider } from "./PersonalDataProvider.ts";

const K2 = randomBytes(32).toString("base64");
const person = { email: "Jean@Example.fr", firstname: "Jean", lastname: null };

describe("PersonalDataProvider", () => {
  it("v1 : colonnes en clair, index = e-mail normalisé, version 1", () => {
    const p = new PersonalDataProvider(parseKeyring(undefined, undefined));
    assert.deepEqual(p.seal(person), {
      key_version: 1,
      email: "Jean@Example.fr",
      email_index: "jean@example.fr",
      firstname: "Jean",
      lastname: null,
    });
  });

  it("v2 : colonnes chiffrées, relues à l'identique avec la version de la ligne", () => {
    const p = new PersonalDataProvider(parseKeyring(`2:${K2}`, "2"));
    const sealed = p.seal(person);
    assert.equal(sealed.key_version, 2);
    assert.ok(!sealed.email.includes("Jean") && !sealed.email_index.includes("jean"));
    assert.equal(sealed.lastname, null);
    assert.deepEqual(
      p.open({
        pd_key_version: 2,
        pd_email: sealed.email,
        pd_firstname: sealed.firstname,
        pd_lastname: sealed.lastname,
      }),
      { email: "Jean@Example.fr", firstname: "Jean", lastname: null },
    );
  });

  it("compte sans ligne de données personnelles (effacé) : tout à null", () => {
    const p = new PersonalDataProvider(parseKeyring(undefined, undefined));
    assert.deepEqual(p.open({ pd_key_version: null, pd_email: null, pd_firstname: null, pd_lastname: null }), {
      email: null,
      firstname: null,
      lastname: null,
    });
  });

  it("emailIndexes couvre toutes les versions du trousseau", () => {
    const p = new PersonalDataProvider(parseKeyring(`2:${K2}`, "1"));
    assert.equal(p.emailIndexes(" A@b.fr ").length, 2);
  });

  it("init : avertit en environnement durci en version 1, avec le bon motif, jamais sinon", () => {
    const warn = mock.method(logger, "warn", () => {});
    const clear = parseKeyring(undefined, undefined);
    new PersonalDataProvider(clear, { NODE_ENV: "production" }).init();
    assert.equal(warn.mock.callCount(), 1);
    assert.match(String(warn.mock.calls[0].arguments[0]), /aucune clé/);
    new PersonalDataProvider(parseKeyring(`2:${K2}`, "1"), { NODE_ENV: "production" }).init();
    assert.equal(warn.mock.callCount(), 2);
    assert.match(String(warn.mock.calls[1].arguments[0]), /version d'écriture 1/);
    new PersonalDataProvider(clear, { NODE_ENV: "development" }).init();
    new PersonalDataProvider(parseKeyring(`2:${K2}`, "2"), { NODE_ENV: "production" }).init();
    assert.equal(warn.mock.callCount(), 2);
    mock.restoreAll();
  });

  it("versions stockées : absentes du trousseau ou plus hautes que l'écriture", () => {
    const ring = parseKeyring(`2:${K2}`, "2");
    assert.deepEqual(assessStoredVersions([1, 2], ring), { missing: [], newer: [] });
    assert.deepEqual(assessStoredVersions([3, 1, 4], ring), { missing: [3, 4], newer: [] });
    assert.deepEqual(assessStoredVersions([2], parseKeyring(`2:${K2}`, "1")), { missing: [], newer: [2] });
  });

  it("assertStoredVersions : refuse une version sans clé sans la nommer autrement que par numéro, tolère un retour arrière", async () => {
    const db = (versions: number[]) => ({
      query: async () => ({ rows: versions.map((key_version) => ({ key_version })) }),
    });
    const p = new PersonalDataProvider(parseKeyring(`2:${K2}`, "2"));
    await p.assertStoredVersions(db([1, 2]));
    await assert.rejects(p.assertStoredVersions(db([1, 5])), /5/);
    const error = mock.method(logger, "error", () => {});
    await new PersonalDataProvider(parseKeyring(`2:${K2}`, "1")).assertStoredVersions(db([1, 2]));
    assert.equal(error.mock.callCount(), 1);
    mock.restoreAll();
  });

  it("le constructeur lit l'environnement et échoue sur une configuration invalide", () => {
    assert.throws(() => new PersonalDataProvider(undefined, { APP_ENCRYPTION_KEYS: "2:abc" }), /invalide/);
    const p = new PersonalDataProvider(undefined, { APP_ENCRYPTION_KEYS: `2:${K2}`, APP_ENCRYPTION_KEY_VERSION: "2" });
    assert.equal(p.currentVersion, 2);
  });
});
