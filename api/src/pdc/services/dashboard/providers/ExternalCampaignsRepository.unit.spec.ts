import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "@/lib/test/assert.ts";
import { ServiceUnavailableException } from "@/ilos/common/index.ts";
import type { DenoPostgresConnection } from "@/ilos/connection-postgres/index.ts";
import { ExternalCampaignsRepository } from "./ExternalCampaignsRepository.ts";

const search = { q: "saint", types: ["com"] as const, limit: 20, offset: 0 };
const repositoryWith = (queryWithTimeout: () => Promise<unknown[]>) =>
  new ExternalCampaignsRepository({ queryWithTimeout } as unknown as DenoPostgresConnection);

describe("ExternalCampaignsRepository.searchTerritories", () => {
  it("renvoie les lignes", async () => {
    const rows = [{ territory_type: "com", territory_code: "42218", territory_label: "Saint-Étienne" }];
    assert.deepStrictEqual(await repositoryWith(() => Promise.resolve(rows)).searchTerritories(search), rows);
  });

  it("délai dépassé (57014) : 503", async () => {
    const repository = repositoryWith(() => Promise.reject({ fields: { code: "57014" } }));
    await assertRejects(() => repository.searchTerritories(search), ServiceUnavailableException);
  });

  it("autre erreur : relancée telle quelle", async () => {
    const boom = new Error("boom");
    const repository = repositoryWith(() => Promise.reject(boom));
    assert.deepStrictEqual(await assertRejects(() => repository.searchTerritories(search)), boom);
  });
});
