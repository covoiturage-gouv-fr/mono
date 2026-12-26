import type { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import { bcrypt_hash } from "#/lib/crypto/index.ts";
import sql from "#/lib/pg/sql.ts";
import type { PersonalDataRow } from "#/pdc/providers/personal-data/PersonalDataProvider.ts";
import { randomString } from "#/lib/uuid/index.ts";
import type { Dex } from "#/pdc/services/auth/dex/generated/api.ts";
import type { Commune } from "../synthetic/carpools.ts";
import { type SeedReport, SyntheticSeeder } from "../synthetic/SyntheticSeeder.ts";
import { generateEdgeCases } from "./edgeCases.ts";
import { credentialPlans, exportPlans, honorRows } from "./extras.ts";
import { ensureFakeGeo } from "./geo.ts";
import { FAKE_EMAIL_DOMAIN, FAKE_EMPLOYER_PREFIX, FAKE_SIREN_PREFIX, type FakeProfile } from "./scales.ts";

type Queryable = <R extends Record<string, unknown>>(q: ReturnType<typeof sql>) => Promise<{ rows: R[] }>;

export type DexPasswords = Pick<Dex, "ListPasswords" | "CreatePassword" | "DeletePassword">;

export interface CreatedCredential {
  operator: string;
  operator_id: number;
  access_key: string;
  secret_key: string;
}

export interface FakeReport extends SeedReport {
  geo: { inserted: number };
  edgeCases: { generated: number; inserted: number };
  extraScopes: number;
  honor: number;
  exports: number;
  credentials: { created: CreatedCredential[]; existing: number } | null;
}

const ROLE = "operator.application";

/** SyntheticSeeder complété (géographie, cas limites, attestations, exports, clés d'API), rejouable sans doublon */
export class FakeGenerator extends SyntheticSeeder {
  protected fake: FakeProfile;
  protected dex: DexPasswords | null;

  constructor(connection: PostgresConnection, profile: FakeProfile, referenceDate: Date, dex: DexPasswords | null) {
    super(connection, profile, referenceDate);
    this.fake = profile;
    this.dex = dex;
  }

  async generate(): Promise<FakeReport> {
    const geo = await ensureFakeGeo(this.connection);
    const seed = await this.run();

    const communes: Record<string, Commune[]> = {};
    for (const territory of this.fake.territories) {
      communes[territory.key] = await this.findCommunes(territory, seed.territories[territory.key]);
    }
    const edges = generateEdgeCases(this.fake, this.referenceDate, communes)
      .map((c) => ({ ...c, operator_id: seed.operators[c.operator] }));
    const inserted = await this.insertCarpools(edges);

    const users = await this.fakeUserIds();
    return {
      ...seed,
      geo,
      edgeCases: { generated: edges.length, inserted },
      extraScopes: await this.seedExtraScopes(users, seed.territories),
      honor: await this.seedHonor(),
      exports: await this.seedExports(users, seed.operators),
      credentials: this.dex ? await this.seedCredentials(this.dex, users, seed.operators) : null,
    };
  }

  protected async fakeUserIds(): Promise<Map<string, number>> {
    return this.fakeUsers(this.connection.getClient());
  }

  // E-mail chiffré : le suffixe se teste après déchiffrement (volume de comptes faible).
  protected async fakeUsers(db: { query: Queryable }): Promise<Map<string, number>> {
    const { rows } = await db.query<{ user_id: number } & PersonalDataRow>(sql`
      SELECT pd.user_id, ${this.personalData.columns()} FROM auth.user_personal_data pd
    `);
    const users = new Map<string, number>();
    for (const row of rows) {
      const { email } = this.personalData.open(row);
      if (email?.endsWith(`@${FAKE_EMAIL_DOMAIN}`)) users.set(email, row.user_id);
    }
    return users;
  }

  protected async seedExtraScopes(users: Map<string, number>, territories: Record<string, number>): Promise<number> {
    let inserted = 0;
    for (const { email, territory } of this.fake.extraScopes) {
      const { rowCount } = await this.connection.getClient().query(sql`
        INSERT INTO auth.user_scopes (user_id, territory_id, is_default)
        VALUES (${users.get(email)}::int, ${territories[territory]}::int, false)
        ON CONFLICT (user_id, territory_id) WHERE territory_id IS NOT NULL DO NOTHING
      `);
      inserted += rowCount ?? 0;
    }
    return inserted;
  }

  protected async seedHonor(): Promise<number> {
    const { rowCount } = await this.connection.getClient().query(sql`
      INSERT INTO honor.tracking (created_at, type, employer)
      SELECT r.created_at, r.type, r.employer
      FROM jsonb_to_recordset(${JSON.stringify(honorRows(this.fake, this.referenceDate))}::jsonb)
        AS r(created_at timestamptz, type varchar, employer varchar)
      WHERE NOT EXISTS (
        SELECT 1 FROM honor.tracking h
        WHERE h.created_at = r.created_at AND h.type = r.type AND h.employer = r.employer
      )
    `);
    return rowCount ?? 0;
  }

  protected async seedExports(users: Map<string, number>, operators: Record<string, number>): Promise<number> {
    const rows = exportPlans(this.fake, this.referenceDate).map((p) => ({
      uuid: p.uuid,
      target: p.target,
      status: p.status,
      created_by: users.get(p.email),
      created_at: p.created_at,
      filename: p.filename,
      file_size: p.file_size,
      error: p.error === null ? null : JSON.stringify(p.error),
      params: {
        start_at: p.start_at,
        end_at: p.end_at,
        operator_id: p.operator ? [operators[p.operator]] : [],
        geo_selector: p.geo_selector,
        display_selector: null,
        tz: "Europe/Paris",
        target: p.target,
      },
    }));
    const { rowCount } = await this.connection.getClient().query(sql`
      INSERT INTO export.exports
        (uuid, target, status, created_by, created_at, updated_at, params, filename, file_size, error)
      SELECT uuid, target, status, created_by, created_at, created_at, params, filename, file_size, error::json
      FROM jsonb_to_recordset(${JSON.stringify(rows)}::jsonb) AS r(
        uuid uuid, target varchar, status varchar, created_by int, created_at timestamp,
        params json, filename varchar, file_size bigint, error text
      )
      ON CONFLICT (uuid) DO NOTHING
    `);
    return rowCount ?? 0;
  }

  // Le secret n'est connu qu'à la création : une clé déjà présente dans Dex est gardée telle quelle
  protected async seedCredentials(
    dex: DexPasswords,
    users: Map<string, number>,
    operators: Record<string, number>,
  ): Promise<NonNullable<FakeReport["credentials"]>> {
    const known = new Set((await dex.ListPasswords({})).passwords?.map((p) => p.email) ?? []);
    const created: CreatedCredential[] = [];
    let existing = 0;

    for (const plan of credentialPlans(this.fake)) {
      const operator_id = operators[plan.operator];
      await this.connection.getClient().query(sql`
        INSERT INTO auth.credentials (token_id, operator_id, label, created_by, created_at)
        VALUES (
          ${plan.token_id}::varchar, ${operator_id}::int, ${plan.label}::varchar,
          ${users.get(`${plan.operator}.admin@${FAKE_EMAIL_DOMAIN}`) ?? null}::int, ${this.referenceDate}::timestamptz
        )
        ON CONFLICT (token_id) DO NOTHING
      `);
      if (known.has(plan.token_id)) {
        existing++;
        continue;
      }
      const secret_key = randomString();
      await dex.CreatePassword({
        password: {
          email: plan.token_id,
          username: `${ROLE}:${operator_id}`,
          hash: new TextEncoder().encode(await bcrypt_hash(secret_key)),
          userId: plan.token_id,
        },
      });
      created.push({ operator: plan.operator, operator_id, access_key: plan.token_id, secret_key });
    }
    return { created, existing };
  }

  /** Supprime toutes les données portant un marqueur fictif (SIREN, e-mail, employeur), en une transaction */
  async reset(): Promise<Record<string, number>> {
    const client = await this.connection.getClient().connect();
    const counts: Record<string, number> = {};
    let operatorIds: number[] = [];
    try {
      await client.query("BEGIN");
      await client.query(sql`
        CREATE TEMP TABLE fake_ops ON COMMIT DROP AS
          SELECT _id FROM operator.operators WHERE siret LIKE ${`${FAKE_SIREN_PREFIX}%`}
      `);
      await client.query(sql`
        CREATE TEMP TABLE fake_companies ON COMMIT DROP AS
          SELECT _id FROM company.companies WHERE siren LIKE ${`${FAKE_SIREN_PREFIX}%`}
      `);
      await client.query(sql`
        CREATE TEMP TABLE fake_users ON COMMIT DROP AS
          SELECT unnest(${[...(await this.fakeUsers(client)).values()]}::int[]) AS _id
      `);
      await client.query(`
        CREATE TEMP TABLE fake_terr ON COMMIT DROP AS
          SELECT _id FROM territory.territory_group WHERE company_id IN (SELECT _id FROM fake_companies);
        CREATE TEMP TABLE fake_policies ON COMMIT DROP AS
          SELECT _id FROM policy.policies WHERE territory_id IN (SELECT _id FROM fake_terr);
        CREATE TEMP TABLE fake_carpools ON COMMIT DROP AS
          SELECT _id FROM carpool_v2.carpools WHERE operator_id IN (SELECT _id FROM fake_ops);
      `);
      operatorIds = (await client.query<{ _id: number }>("SELECT _id FROM fake_ops")).rows.map((r) => r._id);

      const ops = "(SELECT _id FROM fake_ops)";
      const terr = "(SELECT _id FROM fake_terr)";
      const carpools = "(SELECT _id FROM fake_carpools)";
      const deletes: [string, string][] = [
        [
          "policy.incentives",
          `policy_id IN (SELECT _id FROM fake_policies) OR operator_id IN ${ops} OR carpool_id IN ${carpools}`,
        ],
        ["policy.policy_metas", "policy_id IN (SELECT _id FROM fake_policies)"],
        [
          "policy.external",
          ["created_by", "updated_by", "deleted_by"]
            .map((c) => `${c}_operator_id IN ${ops} OR ${c}_territory_id IN ${terr}`).join(" OR "),
        ],
        ["fraudcheck.labels", `carpool_id IN ${carpools}`],
        ["anomaly.labels", `carpool_id IN ${carpools}`],
        ["carpool_v2.terms_violation_error_labels", `carpool_id IN ${carpools}`],
        ["carpool_v2.operator_incentive_counterparts", `carpool_id IN ${carpools}`],
        ["carpool_v2.operator_incentives", `carpool_id IN ${carpools}`],
        ["carpool_v2.status", `carpool_id IN ${carpools}`],
        ["carpool_v2.geo", `carpool_id IN ${carpools}`],
        ["carpool_v2.requests", `carpool_id IN ${carpools} OR operator_id IN ${ops}`],
        ["carpool_v2.carpools", `_id IN ${carpools}`],
        ["cee.cee_application_errors", `operator_id IN ${ops}`],
        ["cee.cee_applications", `operator_id IN ${ops}`],
        ["auth.credentials", `operator_id IN ${ops}`],
        ["export.exports", "created_by IN (SELECT _id FROM fake_users)"],
        [
          "auth.user_scopes",
          `user_id IN (SELECT _id FROM fake_users) OR operator_id IN ${ops} OR territory_id IN ${terr}`,
        ],
        ["auth.users", "_id IN (SELECT _id FROM fake_users)"],
        ["operator.operators", `_id IN ${ops}`],
        ["policy.policies", "_id IN (SELECT _id FROM fake_policies)"],
        ["territory.territory_perimeters", `territory_id IN ${terr}`],
        ["territory.territory_group_selector", `territory_group_id IN ${terr}`],
        ["territory.territory_group", `_id IN ${terr}`],
        ["company.companies", "_id IN (SELECT _id FROM fake_companies)"],
      ];
      for (const [table, where] of deletes) {
        counts[table] = (await client.query(`DELETE FROM ${table} WHERE ${where}`)).rowCount ?? 0;
      }
      counts["honor.tracking"] = (await client.query(sql`
        DELETE FROM honor.tracking WHERE employer LIKE ${`${FAKE_EMPLOYER_PREFIX} %`}
      `)).rowCount ?? 0;
      await client.query("COMMIT");
    } catch (e) {
      await client.query("ROLLBACK");
      throw e;
    } finally {
      client.release();
    }

    if (this.dex) counts["dex.passwords"] = await this.resetDex(this.dex, operatorIds);
    return counts;
  }

  protected async resetDex(dex: DexPasswords, operatorIds: number[]): Promise<number> {
    const usernames = new Set(operatorIds.map((id) => `${ROLE}:${id}`));
    const doomed = ((await dex.ListPasswords({})).passwords ?? [])
      .filter((p) => p.email && usernames.has(p.username ?? ""));
    for (const { email } of doomed) await dex.DeletePassword({ email });
    return doomed.length;
  }
}
