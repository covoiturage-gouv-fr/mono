import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import sql from "#/lib/pg/sql.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import { CampaignRepository } from "./CampaignRepository.ts";

describe("CampaignRepository.findApplicableByRange", () => {
  let db: DbContext;
  let repository: CampaignRepository;
  const ids: Record<string, number> = {};
  const { before, after } = makeDbBeforeAfter();
  const from = new Date("2035-01-08T23:00:00Z");
  const to = new Date("2035-01-15T23:00:00Z");

  async function insert(name: string, start: string, end: string, status = "active", deleted_at: string | null = null) {
    const { rows } = await db.connection.getClient().query<{ _id: number }>(sql`
      INSERT INTO policy.policies (territory_id, start_date, end_date, name, status, handler, deleted_at)
      VALUES (1, ${start}, ${end}, ${name}, ${status}, 'Idfm', ${deleted_at})
      RETURNING _id
    `);
    ids[name] = rows[0]._id;
  }

  beforeAll(async () => {
    db = await before();
    repository = new CampaignRepository(db.connection);
    await insert("covers", "2034-12-31T23:00:00Z", "2035-12-31T23:00:00Z");
    await insert("ends inside", "2034-12-31T23:00:00Z", "2035-01-09T23:00:00Z", "finished");
    await insert("starts inside", "2035-01-14T23:00:00Z", "2035-12-31T23:00:00Z");
    await insert("ends at from", "2034-12-31T23:00:00Z", "2035-01-08T23:00:00Z", "finished");
    await insert("starts at to", "2035-01-15T23:00:00Z", "2035-12-31T23:00:00Z");
    await insert("draft", "2034-12-31T23:00:00Z", "2035-12-31T23:00:00Z", "draft");
    await insert("deleted", "2034-12-31T23:00:00Z", "2035-12-31T23:00:00Z", "active", "2035-01-01T00:00:00Z");
  });

  afterAll(async () => {
    await after(db);
  });

  it("keeps the campaigns with a non-empty time span in the range", async () => {
    assert.deepStrictEqual(
      await repository.findApplicableByRange(from, to),
      [ids["covers"], ids["ends inside"], ids["starts inside"]],
    );
  });
});
