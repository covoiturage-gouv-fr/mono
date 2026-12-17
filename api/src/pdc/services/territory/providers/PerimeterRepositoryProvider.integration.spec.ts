import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import sql from "#/lib/pg/sql.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import { PerimeterRepositoryProvider } from "./PerimeterRepositoryProvider.ts";

// seeded territory 1 (aom:217500016) only covers 91377, 91471 and 91477 in the geo seed
const SEEDED_TERRITORY = 1;

describe("PerimeterRepositoryProvider", () => {
  let repository: PerimeterRepositoryProvider;
  let db: DbContext;
  let territory_id: number;
  const { before, after } = makeDbBeforeAfter();

  beforeAll(async () => {
    db = await before();
    repository = new PerimeterRepositoryProvider(db.connection);
    territory_id = await repository.createTerritory("SCoT de test", undefined, {
      arr: ["91471"],
      valid_from: new Date("2026-01-01T00:00:00Z"),
      valid_to: null,
    });
  });

  afterAll(async () => {
    await after(db);
  });

  async function getArrRange(id: number, from: string, to: string): Promise<string[]> {
    const { rows } = await db.connection.getClient().query<{ arr: string }>(sql`
      SELECT arr FROM territory.get_arr_range(${id}::int, ${from}::timestamptz, ${to}::timestamptz) ORDER BY arr
    `);
    return rows.map((r) => r.arr);
  }

  it("resolves selectors to arr and reports unknown codes", async () => {
    const result = await repository.resolve({
      epci: ["200056232"],
      arr: ["69381"],
      aom: ["123456789"],
    });

    assert.deepStrictEqual(result.arr, ["69381", "91377", "91471", "91477"]);
    assert.deepStrictEqual(result.unknown, ["aom:123456789"]);
  });

  it("resolves a com selector to its arrondissements", async () => {
    const result = await repository.resolve({ com: ["69123"] });
    assert.deepStrictEqual(result.arr, [
      "69381",
      "69382",
      "69383",
      "69384",
      "69385",
      "69386",
      "69387",
      "69388",
      "69389",
    ]);
  });

  it("keeps territory.get_com_by_territory_id results", async () => {
    const { rows } = await db.connection.getClient().query<{ com: string }>(sql`
      SELECT com FROM territory.get_com_by_territory_id(${SEEDED_TERRITORY}, 2021::smallint) ORDER BY com
    `);
    assert.deepStrictEqual(rows.map((r) => r.com), ["91377", "91471", "91477"]);
  });

  it("lists code changes only", async () => {
    await db.connection.getClient().query(sql`
      INSERT INTO geo.com_evolution (year, mod, old_com, new_com, l_mod) VALUES
        (2024, 32, '91471', '91999', 'fusion'),
        (2024, 10, '91477', '91477', 'changement de nom')
    `);
    assert.deepStrictEqual(await repository.findEvolutions(), [{ old_com: "91471", new_com: "91999" }]);
  });

  it("describes arr with their label", async () => {
    const rows = await repository.describe(["91471", "91477"]);
    assert.deepStrictEqual(rows.map((r) => [r.arr, r.label]), [["91471", "Orsay"], ["91477", "Palaiseau"]]);
  });

  it("creates a territory without company and its version 1", async () => {
    assert.deepStrictEqual(await repository.findTerritory(territory_id), { _id: territory_id, name: "SCoT de test" });
    assert.deepStrictEqual((await repository.findByTerritory(territory_id)).map((v) => [v.version, v.arr]), [[1, [
      "91471",
    ]]]);
  });

  it("finds a territory by name, ignoring case and spaces", async () => {
    assert.deepStrictEqual(await repository.findTerritoryByName(" scot DE test "), {
      _id: territory_id,
      name: "SCoT de test",
    });
    assert.deepStrictEqual(await repository.findTerritoryByName("inconnu"), undefined);
  });

  it("refuses an unknown siret", async () => {
    await assertRejects(
      () =>
        repository.createTerritory("inconnu", "00000000000000", {
          arr: ["91471"],
          valid_from: new Date("2026-01-01"),
          valid_to: null,
        }),
      Error,
      "00000000000000",
    );
  });

  it("does not keep the territory when its version is rejected", async () => {
    await assertRejects(() =>
      repository.createTerritory("orphelin", undefined, { arr: [], valid_from: new Date("2026-01-01"), valid_to: null })
    );
    const { rows } = await db.connection.getClient().query(
      sql`SELECT 1 FROM territory.territory_group WHERE name = 'orphelin'`,
    );
    assert.deepStrictEqual(rows.length, 0);
  });

  it("falls back to the selectors when no version covers the date", async () => {
    assert.deepStrictEqual(await repository.getArr(SEEDED_TERRITORY, new Date("2026-01-01")), [
      "91377",
      "91471",
      "91477",
    ]);
    assert.deepStrictEqual(await repository.getArr(territory_id, new Date("2025-06-01")), []);
  });

  it("creates incremental versions", async () => {
    const v2 = await repository.create(territory_id, {
      arr: ["91471", "91477"],
      valid_from: new Date("2026-07-01T00:00:00Z"),
      valid_to: new Date("2026-09-01T00:00:00Z"),
    });

    assert.deepStrictEqual(v2.version, 2);

    const versions = await repository.findByTerritory(territory_id);
    assert.deepStrictEqual(versions.map((v) => [v.version, v.arr, v.valid_to]), [
      [1, ["91471"], null],
      [2, ["91471", "91477"], new Date("2026-09-01T00:00:00Z")],
    ]);
  });

  it("get_arr picks the highest version covering the date", async () => {
    assert.deepStrictEqual(await repository.getArr(territory_id, new Date("2026-03-01")), ["91471"]);
    assert.deepStrictEqual(await repository.getArr(territory_id, new Date("2026-08-01")), ["91471", "91477"]);
    assert.deepStrictEqual(await repository.getArr(territory_id, new Date("2026-09-01")), ["91471"]);
  });

  it("get_arr falls back to the selectors before the first version", async () => {
    await repository.create(SEEDED_TERRITORY, {
      arr: ["91471"],
      valid_from: new Date("2026-01-01T00:00:00Z"),
      valid_to: null,
    });
    assert.deepStrictEqual(await repository.getArr(SEEDED_TERRITORY, new Date("2025-06-01")), [
      "91377",
      "91471",
      "91477",
    ]);
    assert.deepStrictEqual(await repository.getArr(SEEDED_TERRITORY, new Date("2026-06-01")), ["91471"]);
  });

  it("get_arr_range unions the versions overlapping the period", async () => {
    assert.deepStrictEqual(await getArrRange(territory_id, "2026-01-01", "2026-03-01"), ["91471"]);
    assert.deepStrictEqual(await getArrRange(territory_id, "2026-06-01", "2026-08-01"), ["91471", "91477"]);
  });

  it("get_arr_range adds the selectors when versions leave a gap", async () => {
    assert.deepStrictEqual(await getArrRange(SEEDED_TERRITORY, "2026-02-01", "2026-03-01"), ["91471"]);
    assert.deepStrictEqual(await getArrRange(SEEDED_TERRITORY, "2025-12-01", "2026-03-01"), [
      "91377",
      "91471",
      "91477",
    ]);
  });

  it("lists the campaigns owned by the territory", async () => {
    await db.connection.getClient().query(sql`
      INSERT INTO policy.policies (territory_id, name, status, handler, start_date, end_date)
      VALUES (${territory_id}, 'campagne du SCoT', 'draft', 'Idfm', '2026-01-01', '2027-01-01')
    `);
    const policies = await repository.findPolicies(territory_id);
    assert.deepStrictEqual(policies.map((p) => [p.name, p.status]), [["campagne du SCoT", "draft"]]);
  });

  it("rejects an empty perimeter", async () => {
    await assertRejects(() =>
      repository.create(territory_id, { arr: [], valid_from: new Date("2026-01-01"), valid_to: null })
    );
  });

  // last: adds a millesime that every selector resolution above would pick up
  it("get_arr resolves selectors on the latest millesime only, get_arr_range on all of them", async () => {
    await db.connection.getClient().query(sql`
      INSERT INTO geo.perimeters
      SELECT (jsonb_populate_record(p, jsonb_build_object(
        'id', (SELECT MAX(id) + 1 FROM geo.perimeters), 'year', 2020, 'arr', '91000', 'com', '91000'
      ))).*
      FROM geo.perimeters p
      WHERE p.arr = '91377' AND p.year = 2021
    `);

    assert.deepStrictEqual(await repository.getArr(SEEDED_TERRITORY, new Date("2025-06-01")), [
      "91377",
      "91471",
      "91477",
    ]);
    assert.deepStrictEqual(await getArrRange(SEEDED_TERRITORY, "2025-01-01", "2025-06-01"), [
      "91000",
      "91377",
      "91471",
      "91477",
    ]);
  });
});
