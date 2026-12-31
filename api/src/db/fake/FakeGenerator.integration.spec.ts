import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import sql from "#/lib/pg/sql.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import type { Password } from "#/pdc/services/auth/dex/generated/api.ts";
import { isValidSiret } from "../synthetic/siret.ts";
import { EDGE_CASES } from "./edgeCases.ts";
import { type DexPasswords, FakeGenerator, type FakeReport } from "./FakeGenerator.ts";
import { buildFakeProfile, FAKE_EMAIL_DOMAIN, FAKE_SIREN_PREFIX } from "./scales.ts";

const referenceDate = new Date("2026-12-01T00:00:00Z");
const profile = buildFakeProfile("42", "small", "2026-12-01");

class MemoryDex implements DexPasswords {
  passwords = new Map<string, Password>();
  async ListPasswords() {
    return { passwords: [...this.passwords.values()] };
  }
  async CreatePassword({ password }: { password?: Password }) {
    this.passwords.set(password!.email!, password!);
    return { alreadyExists: false };
  }
  async DeletePassword({ email }: { email?: string }) {
    return { notFound: !this.passwords.delete(email!) };
  }
}

describe("FakeGenerator", () => {
  let db: DbContext;
  let report: FakeReport;
  const dex = new MemoryDex();
  const { before, after } = makeDbBeforeAfter();
  const generator = () => new FakeGenerator(db.connection, profile, referenceDate, dex);
  const query = async <T extends Record<string, unknown>>(q: ReturnType<typeof sql>) =>
    (await db.connection.getClient().query<T>(q)).rows;

  async function counts() {
    const [row] = await query<Record<string, number>>(sql`
      SELECT
        (SELECT count(*)::int FROM company.companies) AS companies,
        (SELECT count(*)::int FROM operator.operators) AS operators,
        (SELECT count(*)::int FROM territory.territory_group) AS territories,
        (SELECT count(*)::int FROM territory.territory_perimeters) AS perimeters,
        (SELECT count(*)::int FROM auth.users) AS users,
        (SELECT count(*)::int FROM auth.user_scopes) AS scopes,
        (SELECT count(*)::int FROM auth.credentials) AS credentials,
        (SELECT count(*)::int FROM policy.policies) AS policies,
        (SELECT count(*)::int FROM carpool_v2.carpools) AS carpools,
        (SELECT count(*)::int FROM carpool_v2.status) AS statuses,
        (SELECT count(*)::int FROM carpool_v2.geo) AS geos,
        (SELECT count(*)::int FROM carpool_v2.requests) AS requests,
        (SELECT count(*)::int FROM honor.tracking) AS honor,
        (SELECT count(*)::int FROM export.exports) AS exports
    `);
    return row;
  }

  async function fingerprint() {
    return await query(sql`
      SELECT cc.operator_journey_id, cc.uuid::text, cc.start_datetime, cc.distance, cs.acquisition_status::text
      FROM carpool_v2.carpools cc
      JOIN carpool_v2.status cs ON cs.carpool_id = cc._id
      JOIN operator.operators oo ON oo._id = cc.operator_id
      WHERE oo.siret LIKE ${`${FAKE_SIREN_PREFIX}%`}
      ORDER BY cc.operator_journey_id
    `);
  }

  const trips = 2 * 3 * 50 + EDGE_CASES.length * 2;
  let initial: Record<string, number>;

  beforeAll(async () => {
    db = await before();
    initial = await counts();
    report = await generator().generate();
  });

  afterAll(async () => {
    await after(db);
  });

  it("generates the small scale", async () => {
    const delta = Object.fromEntries(Object.entries(await counts()).map(([k, v]) => [k, v - initial[k]]));
    assert.deepStrictEqual(delta, {
      companies: 4,
      operators: 2,
      territories: 2,
      perimeters: 2,
      users: 11,
      scopes: 10,
      credentials: 2,
      policies: 4,
      carpools: trips,
      statuses: trips,
      geos: trips,
      requests: trips,
      honor: 30,
      exports: 15,
    });
    assert.deepStrictEqual(report.geo, { inserted: 17 });
    assert.deepStrictEqual(report.credentials?.created.length, 2);
    assert.deepStrictEqual(dex.passwords.size, 2);
  });

  it("links every row to an existing parent", async () => {
    const [orphans] = await query<Record<string, number>>(sql`
      SELECT
        (SELECT count(*)::int FROM carpool_v2.carpools cc WHERE NOT EXISTS (
          SELECT 1 FROM carpool_v2.status s WHERE s.carpool_id = cc._id
        ) OR NOT EXISTS (SELECT 1 FROM carpool_v2.geo g WHERE g.carpool_id = cc._id)) AS carpools,
        (SELECT count(*)::int FROM carpool_v2.geo g WHERE NOT EXISTS (
          SELECT 1 FROM geo.perimeters p WHERE p.arr = g.start_geo_code
        ) OR NOT EXISTS (SELECT 1 FROM geo.perimeters p WHERE p.arr = g.end_geo_code)) AS geo_codes,
        (SELECT count(*)::int FROM auth.credentials c WHERE NOT EXISTS (
          SELECT 1 FROM operator.operators o WHERE o._id = c.operator_id
        )) AS credentials,
        (SELECT count(*)::int FROM export.exports e WHERE NOT EXISTS (
          SELECT 1 FROM auth.users u WHERE u._id = e.created_by
        )) AS exports,
        (SELECT count(*)::int FROM policy.policies p WHERE NOT EXISTS (
          SELECT 1 FROM territory.territory_group t WHERE t._id = p.territory_id
        )) AS policies,
        (SELECT count(*)::int FROM auth.users u
          JOIN auth.user_personal_data pd ON pd.user_id = u._id WHERE pd.email LIKE ${`%@${FAKE_EMAIL_DOMAIN}`}
          AND u.role <> 'registry.admin' AND u.role <> 'registry.user'
          AND NOT EXISTS (SELECT 1 FROM auth.user_scopes s WHERE s.user_id = u._id AND s.is_default)) AS unscoped
    `);
    assert.deepStrictEqual(orphans, {
      carpools: 0,
      geo_codes: 0,
      credentials: 0,
      exports: 0,
      policies: 0,
      unscoped: 0,
    });
  });

  it("keeps the Dex keys and their metadata in sync", async () => {
    const rows = await query<{ token_id: string; operator_id: number }>(sql`
      SELECT token_id, operator_id FROM auth.credentials ORDER BY token_id
    `);
    assert.deepStrictEqual(
      rows.map((r) => [r.token_id, `operator.application:${r.operator_id}`]),
      [...dex.passwords.values()].map((p) => [p.email, p.username]).sort(),
    );
  });

  it("only writes valid fictitious SIRET", async () => {
    const rows = await query<{ siret: string }>(sql`
      SELECT siret FROM company.companies WHERE siren LIKE ${`${FAKE_SIREN_PREFIX}%`}
    `);
    assert.deepStrictEqual(rows.length, 4);
    assert(rows.every((r) => isValidSiret(r.siret)));
  });

  it("covers statuses, edge cases and campaign states", async () => {
    const statuses = await query<{ s: string }>(sql`
      SELECT DISTINCT acquisition_status::text AS s FROM carpool_v2.status ORDER BY 1
    `);
    for (const status of ["canceled", "expired", "failed", "processed", "received", "terms_violation_error"]) {
      assert(statuses.some((r) => r.s === status), status);
    }
    const [{ minors }] = await query<{ minors: number }>(sql`
      SELECT count(*)::int AS minors FROM carpool_v2.carpools WHERE NOT passenger_over_18
    `);
    assert.deepStrictEqual(minors, 2);
    assert.deepStrictEqual(
      report.policies.map((p) => `${p.handler}:${p.status}`).sort(),
      [
        "covoit_idfm_2026:active",
        "ecov_idfm_2026:active",
        "grand_chatellerault_2025:finished",
        "grand_chatellerault_2026:active",
      ],
    );
  });

  it("is idempotent", async () => {
    const before = { counts: await counts(), trips: await fingerprint() };
    const second = await generator().generate();
    assert.deepStrictEqual(second.carpools.inserted, 0);
    assert.deepStrictEqual(second.edgeCases.inserted, 0);
    assert.deepStrictEqual([second.honor, second.exports, second.extraScopes], [0, 0, 0]);
    assert.deepStrictEqual(second.credentials, { created: [], existing: 2 });
    assert.deepStrictEqual({ counts: await counts(), trips: await fingerprint() }, before);
  });

  it("purges then regenerates the same dataset", async () => {
    const first = await fingerprint();
    const purged = await generator().reset();
    assert.deepStrictEqual(purged["carpool_v2.carpools"], trips);
    assert.deepStrictEqual(purged["dex.passwords"], 2);
    assert.deepStrictEqual(dex.passwords.size, 0);
    assert.deepStrictEqual(await counts(), initial);

    await generator().generate();
    assert.deepStrictEqual(await fingerprint(), first);
  });
});
