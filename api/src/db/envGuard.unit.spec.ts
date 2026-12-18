import { describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { assertDataEnv, assertNodeEnvNotProduction, FAKE_ENVS, SEED_ENVS } from "./envGuard.ts";

describe("db / garde d'environnement", () => {
  it("accepte les environnements de la liste", () => {
    for (const appEnv of ["local", "test", "dev", " Local "]) assertDataEnv({ appEnv, nodeEnv: "local" }, SEED_ENVS);
    for (const appEnv of ["pentest", "recette"]) assertDataEnv({ appEnv, nodeEnv: undefined }, FAKE_ENVS);
  });

  it("refuse un APP_ENV absent", () => {
    assertThrows(() => assertDataEnv({ appEnv: undefined, nodeEnv: "local" }, SEED_ENVS), Error, "APP_ENV");
    assertThrows(() => assertDataEnv({ appEnv: " ", nodeEnv: "local" }, SEED_ENVS), Error, "APP_ENV");
  });

  it("refuse tout APP_ENV hors liste", () => {
    for (const appEnv of ["production", "prod", "demo", "shadow", "staging", "preprod", "sandbox"]) {
      assertThrows(() => assertDataEnv({ appEnv, nodeEnv: "local" }, FAKE_ENVS), Error, "interdite", appEnv);
    }
    for (const appEnv of ["pentest", "recette"]) {
      assertThrows(() => assertDataEnv({ appEnv, nodeEnv: "local" }, SEED_ENVS), Error, "interdite", appEnv);
    }
  });

  it("refuse NODE_ENV=production quel que soit APP_ENV", () => {
    for (const nodeEnv of ["production", " Production "]) {
      assertThrows(() => assertDataEnv({ appEnv: "local", nodeEnv }, FAKE_ENVS), Error, "NODE_ENV", nodeEnv);
      assertThrows(() => assertNodeEnvNotProduction(nodeEnv), Error, "NODE_ENV", nodeEnv);
    }
    assertNodeEnvNotProduction(undefined);
    assertNodeEnvNotProduction("local");
  });
});
