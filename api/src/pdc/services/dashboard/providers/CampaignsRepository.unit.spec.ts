import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertStringIncludes } from "#/lib/test/assert.ts";
import { Sql } from "#/lib/pg/sql.ts";
import { CampaignsRepository } from "./CampaignsRepository.ts";

function setup() {
  const queries: string[] = [];
  const connection = {
    getClient: () => ({
      query: (q: Sql) => {
        queries.push(q.strings.join("?").replace(/\s+/g, " "));
        return Promise.resolve({ rows: [{ total: 0 }] });
      },
    }),
  };
  // deno-lint-ignore no-explicit-any
  return { queries, repository: new CampaignsRepository(connection as any, {} as any, {} as any) };
}

describe("CampaignsRepository.getCampaigns", () => {
  it("exclut les campagnes supprimées, dans la liste et dans le comptage", async () => {
    const { queries, repository } = setup();
    await repository.getCampaigns({ territory_id: 1 });
    assert.deepStrictEqual(queries.length, 2);
    for (const q of queries) assertStringIncludes(q, "a.deleted_at IS NULL");
  });

  it("exclut les brouillons pour un opérateur, dans la liste et dans le comptage", async () => {
    const { queries, repository } = setup();
    await repository.getCampaigns({ operator_id: 4 });
    for (const q of queries) assertStringIncludes(q, "a.status <> 'draft'");
  });

  it("garde les brouillons pour un territoire", async () => {
    const { queries, repository } = setup();
    await repository.getCampaigns({ territory_id: 1 });
    for (const q of queries) assert.deepStrictEqual(q.includes("draft"), false);
  });
});
