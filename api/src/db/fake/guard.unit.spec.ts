import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { assertFakeAllowed, assertHostAllowed, hostOf } from "./guard.ts";

const local = "postgres://postgres:postgres@127.0.0.1:5432/local";

describe("fake / guard", () => {
  it("accepts a local environment on a local database", () => {
    for (const host of ["localhost", "127.0.0.1", "[::1]", "postgres"]) {
      assertFakeAllowed({ appEnv: "local", pgUrl: `postgres://u:p@${host}:5432/db`, allowHosts: [] });
    }
    assertFakeAllowed({ appEnv: "recette", pgUrl: local, allowHosts: [] });
  });

  it("checks the Dex host the same way", () => {
    assertHostAllowed("dex", [], "Hôte Dex");
    assertHostAllowed("DEX.example.org", ["dex.example.org"], "Hôte Dex");
    assertThrows(() => assertHostAllowed("dex.example.org", [], "Hôte Dex"), Error, "Hôte Dex 'dex.example.org'");
  });

  it("refuses production and demo, whatever the flags", () => {
    for (const appEnv of ["production", "Production", "prod", "demo", " DEMO "]) {
      assertThrows(
        () => assertFakeAllowed({ appEnv, pgUrl: local, allowHosts: ["127.0.0.1"] }),
        Error,
        "interdite",
        appEnv,
      );
    }
  });

  it("refuses an environment outside the allow list and the production image", () => {
    assertThrows(() => assertFakeAllowed({ appEnv: "staging", pgUrl: local, allowHosts: [] }), Error, "interdite");
    assertThrows(
      () => assertFakeAllowed({ appEnv: "local", nodeEnv: "production", pgUrl: local, allowHosts: [] }),
      Error,
      "NODE_ENV",
    );
    assertFakeAllowed({ appEnv: "pentest", nodeEnv: "local", pgUrl: local, allowHosts: [] });
  });

  it("refuses a missing environment", () => {
    assertThrows(() => assertFakeAllowed({ appEnv: undefined, pgUrl: local, allowHosts: [] }), Error, "APP_ENV");
    assertThrows(() => assertFakeAllowed({ appEnv: " ", pgUrl: local, allowHosts: [] }), Error, "APP_ENV");
  });

  it("refuses a remote database without an explicit flag", () => {
    const pgUrl = "postgres://u:p@db.example.org:5432/rpc";
    assertThrows(() => assertFakeAllowed({ appEnv: "recette", pgUrl, allowHosts: [] }), Error, "--allow-host");
    assertThrows(
      () => assertFakeAllowed({ appEnv: "recette", pgUrl, allowHosts: ["other.example.org"] }),
      Error,
      "--allow-host",
    );
    assertFakeAllowed({ appEnv: "recette", pgUrl, allowHosts: ["db.example.org"] });
  });

  it("refuses an unparsable database url", () => {
    assertThrows(() => assertFakeAllowed({ appEnv: "local", pgUrl: "nope", allowHosts: [] }), Error, "illisible");
  });

  it("reads the host of a url", () => {
    assertThrows(() => hostOf("nope"), Error, "illisible");
    assert.deepStrictEqual(hostOf(local), "127.0.0.1");
    assert.deepStrictEqual(hostOf("postgres://u@[::1]:5432/db"), "::1");
    assert.deepStrictEqual(hostOf("postgres://u@DB.Example.org/db"), "db.example.org");
  });
});
