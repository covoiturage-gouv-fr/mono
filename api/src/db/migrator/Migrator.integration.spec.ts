import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { env_or_fail } from "#/lib/env/index.ts";
import sql from "#/lib/pg/sql.ts";
import { Migrator } from "./Migrator.ts";
import { adminIleDeFrance, adminMaxiCovoit } from "../seeds/users.ts";

describe("seed", () => {
  const mig = new Migrator(env_or_fail("APP_POSTGRES_URL"));
  before(async () => {
    await mig.create();
    await mig.up();
    await mig.migrate({ verbose: false });
    await mig.seed();
  });

  after(async () => {
    await mig.drop();
    await mig.down();
  });

  it("should seed territories", async () => {
    const { rows } = await mig.testConn.getClient().query<{ count: number }>(sql`SELECT count(*) FROM geo.perimeters`);
    assert.deepStrictEqual(rows[0].count, 17);
  });

  it("should let sequences hand out ids past the seeded ones", async () => {
    const { rows } = await mig.testConn.getClient().query<
      { operator_id: number; operator_max: number; company_id: number; company_max: number }
    >(sql`
      SELECT
        nextval('operator.operators__id_seq')::int AS operator_id,
        (SELECT MAX(_id) FROM operator.operators)::int AS operator_max,
        nextval('company.companies__id_seq')::int AS company_id,
        (SELECT MAX(_id) FROM company.companies)::int AS company_max
    `);
    assert.deepStrictEqual(rows[0].operator_id > rows[0].operator_max, true);
    assert.deepStrictEqual(rows[0].company_id > rows[0].company_max, true);
  });

  it("should restore user scopes when seeding twice", async () => {
    await mig.testConn.getClient().query(sql`DELETE FROM auth.user_scopes`);

    await mig.seedUser(adminMaxiCovoit);
    await mig.seedUser(adminIleDeFrance);

    const { rows } = await mig.testConn.getClient().query<
      { email: string; operator_id: number | null; territory_id: number | null }
    >(sql`
        SELECT pd.email, s.operator_id, s.territory_id
        FROM auth.user_scopes s
        JOIN auth.user_personal_data pd ON pd.user_id = s.user_id
        WHERE pd.email IN (${adminMaxiCovoit.email}, ${adminIleDeFrance.email})
        ORDER BY pd.email
      `);

    assert.deepStrictEqual(rows, [
      { email: adminMaxiCovoit.email, operator_id: 1, territory_id: null },
      { email: adminIleDeFrance.email, operator_id: null, territory_id: 1 },
    ]);
  });
});
