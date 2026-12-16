import process from "node:process";
import assert from "node:assert/strict";
import { afterEach, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { type ContextType, NotFoundException } from "#/ilos/common/index.ts";
import { ExternalCampaignsFeatureMiddleware } from "./ExternalCampaignsFeatureMiddleware.ts";

describe("ExternalCampaignsFeatureMiddleware", () => {
  const middleware = new ExternalCampaignsFeatureMiddleware();
  const next = async () => "next() called";
  const ctx = { call: {}, channel: { service: "proxy" } } as ContextType;
  const KEY = "APP_FEATURE_EXTERNAL_CAMPAIGNS";

  afterEach(() => {
    delete process.env[KEY];
  });

  it("404 quand la variable est absente", async () => {
    delete process.env[KEY];
    await assertRejects(() => middleware.process({}, ctx, next, undefined), NotFoundException);
  });

  it("404 quand la variable vaut autre chose que true", async () => {
    process.env[KEY] = "false";
    await assertRejects(() => middleware.process({}, ctx, next, undefined), NotFoundException);
  });

  it("passe quand la variable vaut true", async () => {
    process.env[KEY] = "true";
    assert.deepStrictEqual(await middleware.process({}, ctx, next, undefined), "next() called");
  });

  describe("clé d'API opérateur", () => {
    const apiKey = (api_version_range: string) =>
      ({
        call: { user: { role: "operator.application" }, api_version_range },
        channel: { service: "proxy" },
      }) as ContextType;
    const session = (api_version_range: string) =>
      ({ call: { user: { role: "operator.admin" }, api_version_range }, channel: { service: "proxy" } }) as ContextType;

    it("passe en v3.6", async () => {
      process.env[KEY] = "true";
      for (const v of ["3.6", "3.6.0", "v3.6"]) {
        assert.deepStrictEqual(await middleware.process({}, apiKey(v), next, undefined), "next() called", v);
      }
    });

    it("404 avant la v3.6, même flag allumé", async () => {
      process.env[KEY] = "true";
      for (const v of ["3", "3.3", "3.4", "3.5", "v3.5", "3.x", "", "*"]) {
        await assertRejects(() => middleware.process({}, apiKey(v), next, undefined), NotFoundException, undefined, v);
      }
    });

    it("l'espace partenaires (session) reste en /v3", async () => {
      process.env[KEY] = "true";
      assert.deepStrictEqual(await middleware.process({}, session("3"), next, undefined), "next() called");
    });
  });
});
