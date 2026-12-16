import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { isRpcEndpointEnabled } from "./rpcEndpointEnabled.ts";

describe("isRpcEndpointEnabled", () => {
  it("ouvre le canal en local et pour les suites de tests", () => {
    assert.deepStrictEqual(isRpcEndpointEnabled("local", false), true);
    assert.deepStrictEqual(isRpcEndpointEnabled("test", false), true);
    assert.deepStrictEqual(isRpcEndpointEnabled(["local", "local"], false), true);
  });

  it("le ferme partout ailleurs", () => {
    assert.deepStrictEqual(isRpcEndpointEnabled("production", false), false);
    assert.deepStrictEqual(isRpcEndpointEnabled("demo", false), false);
    assert.deepStrictEqual(isRpcEndpointEnabled("staging", false), false);
  });

  // NODE_ENV et APP_ENV sont lus tous les deux : un désaccord ne doit pas ouvrir la voie.
  it("le ferme si un seul des environnements n'est pas de développement", () => {
    assert.deepStrictEqual(isRpcEndpointEnabled(["local", "production"], false), false);
    assert.deepStrictEqual(isRpcEndpointEnabled([], false), false);
  });

  it("le drapeau force l'ouverture, y compris en production", () => {
    assert.deepStrictEqual(isRpcEndpointEnabled("production", true), true);
  });
});
