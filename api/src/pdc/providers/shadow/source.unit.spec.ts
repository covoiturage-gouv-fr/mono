import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { assertShadowEnv, parseInstant, shadowSourcePoolConfig } from "./source.ts";

const URL_ = "postgres://shadow_ro:p%40ss@db.example:6543/prod";

describe("assertShadowEnv", () => {
  it("passe en shadow, refuse ailleurs", () => {
    assertShadowEnv({ APP_ENV: "shadow", NODE_ENV: "production" });
    for (const APP_ENV of ["production", "demo", "local", undefined]) {
      assertThrows(() => assertShadowEnv({ APP_ENV }), Error, "APP_ENV=shadow");
    }
  });
});

describe("shadowSourcePoolConfig", () => {
  it("exige SHADOW_SOURCE_POSTGRES_URL", () => {
    assertThrows(() => shadowSourcePoolConfig({}), Error, "SHADOW_SOURCE_POSTGRES_URL");
  });

  it("vérifie le certificat et l'hôte avec la CA fournie, session en lecture seule", () => {
    const dir = mkdtempSync(join(tmpdir(), "shadow-ca-"));
    const path = join(dir, "ca.pem");
    writeFileSync(path, "-----BEGIN CERTIFICATE-----\nX\n-----END CERTIFICATE-----\n");
    const config = shadowSourcePoolConfig({
      SHADOW_SOURCE_POSTGRES_URL: URL_,
      SHADOW_SOURCE_POSTGRES_CA_PATH: path,
    });
    assert.deepStrictEqual(config.ssl, {
      ca: "-----BEGIN CERTIFICATE-----\nX\n-----END CERTIFICATE-----",
      rejectUnauthorized: true,
    });
    assert.deepStrictEqual(
      [config.host, config.port, config.user, config.password, config.database],
      ["db.example", 6543, "shadow_ro", "p@ss", "prod"],
    );
    assert.match(String(config.options), /default_transaction_read_only=on/);
    assert.match(String(config.options), /TimeZone=UTC/);
  });

  it("sslmode sans CA : racines système, toujours vérifié", () => {
    assert.deepStrictEqual(
      shadowSourcePoolConfig({ SHADOW_SOURCE_POSTGRES_URL: `${URL_}?sslmode=verify-full` }).ssl,
      true,
    );
  });

  it("refuse une connexion en clair, sauf APP_POSTGRES_INSECURE hors environnement durci", () => {
    assertThrows(() => shadowSourcePoolConfig({ SHADOW_SOURCE_POSTGRES_URL: URL_ }), Error, "TLS");
    assertThrows(
      () =>
        shadowSourcePoolConfig({ SHADOW_SOURCE_POSTGRES_URL: URL_, APP_POSTGRES_INSECURE: "true", APP_ENV: "shadow" }),
      Error,
      "TLS",
    );
    assert.deepStrictEqual(
      shadowSourcePoolConfig({ SHADOW_SOURCE_POSTGRES_URL: URL_, APP_POSTGRES_INSECURE: "true" }).ssl,
      false,
    );
  });

  it("refuse un fichier CA vide", () => {
    const dir = mkdtempSync(join(tmpdir(), "shadow-ca-"));
    const path = join(dir, "ca.pem");
    writeFileSync(path, "\n");
    assertThrows(
      () => shadowSourcePoolConfig({ SHADOW_SOURCE_POSTGRES_URL: URL_, SHADOW_SOURCE_POSTGRES_CA_PATH: path }),
      Error,
      "SHADOW_SOURCE_POSTGRES_CA_PATH",
    );
  });
});

describe("parseInstant", () => {
  it("date-heure ISO avec fuseau", () => {
    assert.deepStrictEqual(parseInstant("2026-12-12T10:35:00Z", "--from"), "2026-12-12T10:35:00.000Z");
    assert.deepStrictEqual(parseInstant("2026-12-12T11:35:00+01:00", "--from"), "2026-12-12T10:35:00.000Z");
  });
  it("refuse une valeur illisible ou sans fuseau", () => {
    assertThrows(() => parseInstant("hier", "--from"), Error, "--from");
    assertThrows(() => parseInstant("2026-12-12T10:35:00", "--to"), Error, "--to");
  });
});
