import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { appUrlsDiverge, callbackUrl, mergeOrigins, pickAppUrl } from "./urls.ts";

describe("pickAppUrl", () => {
  it("préfère APP_APP_URL", () => {
    assert.deepStrictEqual(pickAppUrl("https://app.example", "https://legacy.example"), "https://app.example");
  });

  it("retombe sur l'ancien nom quand le nouveau est absent", () => {
    assert.deepStrictEqual(pickAppUrl(undefined, "https://legacy.example"), "https://legacy.example");
  });

  it("retombe sur le défaut quand aucun n'est posé", () => {
    assert.deepStrictEqual(pickAppUrl(undefined, undefined), "http://localhost:4200");
  });

  it("ignore une valeur vide", () => {
    assert.deepStrictEqual(pickAppUrl("", "https://legacy.example"), "https://legacy.example");
  });
});

describe("appUrlsDiverge", () => {
  it("signale deux valeurs différentes : l'une des deux sera ignorée", () => {
    assert.deepStrictEqual(appUrlsDiverge("https://app.example", "https://autre.example"), true);
  });

  it("ne signale rien quand elles coïncident", () => {
    assert.deepStrictEqual(appUrlsDiverge("https://app.example", "https://app.example"), false);
  });

  it("ne signale rien quand l'ancien nom n'est pas posé", () => {
    assert.deepStrictEqual(appUrlsDiverge("https://app.example", undefined), false);
  });
});

describe("callbackUrl", () => {
  it("déduit le rappel de l'origine de l'API", () => {
    assert.deepStrictEqual(
      callbackUrl("http://localhost:3000", "/auth/login/callback"),
      "http://localhost:3000/auth/login/callback",
    );
  });

  it("tolère une barre oblique finale", () => {
    assert.deepStrictEqual(
      callbackUrl("http://localhost:3000/", "/auth/login/callback"),
      "http://localhost:3000/auth/login/callback",
    );
  });

  it("garde le port et le schéma", () => {
    assert.deepStrictEqual(
      callbackUrl("https://api.example:8443", "/auth/logout/callback"),
      "https://api.example:8443/auth/logout/callback",
    );
  });
});

describe("mergeOrigins", () => {
  it("découpe sur la virgule et retire les espaces", () => {
    assert.deepStrictEqual(mergeOrigins("https://a.example, https://b.example"), [
      "https://a.example",
      "https://b.example",
    ]);
  });

  it("fusionne plusieurs variables sans doublon", () => {
    assert.deepStrictEqual(mergeOrigins("https://a.example", "https://a.example,https://b.example"), [
      "https://a.example",
      "https://b.example",
    ]);
  });

  it("ignore les valeurs absentes ou vides", () => {
    assert.deepStrictEqual(mergeOrigins(undefined, "", "https://a.example"), ["https://a.example"]);
  });
});
