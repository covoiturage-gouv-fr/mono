import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";

import { NotFoundException } from "#/ilos/common/index.ts";
import { type DenoDbContext, makeDenoDbBeforeAfter } from "#/pdc/providers/test/dbMacro.ts";

import { LocalGeoProvider } from "../providers/LocalGeoProvider.ts";

describe("LocalGeoProvider", () => {
  let db: DenoDbContext;
  let provider: LocalGeoProvider;
  const { before: dbBefore, after: dbAfter } = makeDenoDbBeforeAfter();

  before(async () => {
    db = await dbBefore();
    provider = new LocalGeoProvider(db.connection);
  });

  after(async () => {
    await dbAfter(db);
  });

  it("positionToInsee returns the commune INSEE for a point inside a seeded polygon", async () => {
    const arr = await provider.positionToInsee({ lat: 48.721505, lon: 2.26188 });
    assert.deepStrictEqual(arr, "91377");
  });

  it("positionToInsee throws NotFoundException when no polygon nor closest-com fixture matches", async () => {
    await assertRejects(
      () => provider.positionToInsee({ lat: 0, lon: 0 }),
      NotFoundException,
    );
  });
});
