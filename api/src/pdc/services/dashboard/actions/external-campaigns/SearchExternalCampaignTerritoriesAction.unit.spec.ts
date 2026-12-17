import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { HandlerMeta } from "@/ilos/common/index.ts";
import type {
  ExternalCampaignsRepositoryInterfaceResolver,
} from "@/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";
import { SearchExternalCampaignTerritoriesAction } from "./SearchExternalCampaignTerritoriesAction.ts";

const fake = () => {
  const calls: unknown[] = [];
  const repository = {
    searchTerritories: (search: unknown) => {
      calls.push(search);
      return Promise.resolve([{ territory_type: "com", territory_code: "42218", territory_label: "Saint-Étienne" }]);
    },
  } as unknown as ExternalCampaignsRepositoryInterfaceResolver;
  return { action: new SearchExternalCampaignTerritoriesAction(repository), calls };
};

describe("SearchExternalCampaignTerritoriesAction", () => {
  it("tous les types, 20 résultats, depuis le début par défaut", async () => {
    const { action, calls } = fake();
    const result = await action.handle({ q: "saint" });
    assert.deepStrictEqual(calls, [{
      q: "saint",
      types: ["com", "epci", "aom", "dep", "reg", "country", "custom"],
      limit: 20,
      offset: 0,
    }]);
    assert.deepStrictEqual(result[0].territory_code, "42218");
  });

  it("transmet les types sans doublon, la limite et le décalage", async () => {
    const { action, calls } = fake();
    await action.handle({ q: "saint", type: ["com", "epci", "com"], limit: 5, offset: 10 });
    assert.deepStrictEqual(calls, [{ q: "saint", types: ["com", "epci"], limit: 5, offset: 10 }]);
  });

  describe("accès", () => {
    const meta = (key: symbol) => Reflect.getMetadata(key, SearchExternalCampaignTerritoriesAction);
    const middlewares = () => meta(HandlerMeta.MIDDLEWARES) as [string, unknown][];

    it("GET /external-campaign/territories, distinct de la suppression par uuid", () => {
      const route = meta(HandlerMeta.API_ROUTE);
      assert.deepStrictEqual([route.method, route.path], ["GET", "/external-campaign/territories"]);
    });

    it("limite dédiée à la recherche, hors du seau par défaut", () => {
      assert.deepStrictEqual(meta(HandlerMeta.API_ROUTE).rateLimiter, {
        key: "rl-territory-search",
        limit: 60,
        windowMinute: 1,
      });
    });

    it("cache privé d'une heure sur la réponse 200", async () => {
      const headers: Record<string, string> = {};
      let body: unknown;
      const res = {
        set: (k: string, v: string) => (headers[k] = v),
        json: (b: unknown) => (body = b),
      };
      await meta(HandlerMeta.API_ROUTE).responseFn(res, [{ territory_code: "42218" }]);
      assert.deepStrictEqual(headers, { "Cache-Control": "private, max-age=3600" });
      assert.deepStrictEqual(body, [{ territory_code: "42218" }]);
    });

    it("le drapeau et la version de la clé d'API passent d'abord, comme les autres actions", () => {
      assert.deepStrictEqual(middlewares()[0][0], "dashboard.external_campaigns_feature");
      assert.deepStrictEqual(middlewares()[1][0], "validate");
    });

    it("mêmes rôles que la création, permission dédiée", () => {
      const names = middlewares().map(([, config]) => String(JSON.stringify(config)));
      assert.deepStrictEqual(names.some((n) => n.includes("operator.external_campaign.territories")), true);
      assert.deepStrictEqual(names.some((n) => n.includes("territory.external_campaign.territories")), true);
      assert.deepStrictEqual(names.some((n) => n.includes("registry.external_campaign.territories")), true);
    });
  });
});
