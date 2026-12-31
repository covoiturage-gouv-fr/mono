import { provider } from "#/ilos/common/meta.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { raw } from "#/lib/pg/sql.ts";
import {
  PERSONAL_DATA_TABLE,
  PersonalDataProvider,
  type PersonalDataRow,
} from "#/pdc/providers/personal-data/PersonalDataProvider.ts";

export type CredentialsMeta = {
  label: string | null;
  created_at: Date | null;
  last_used_at: Date | null;
  created_by_firstname: string | null;
  created_by_lastname: string | null;
  created_by_role: string | null;
};

export class CredentialsRepository {
  static readonly ilos = provider();
  static readonly inject = [PostgresConnection, PersonalDataProvider] as const;

  protected connection: PostgresConnection;
  protected personalData: PersonalDataProvider;
  constructor(connection: PostgresConnection, personalData: PersonalDataProvider) {
    this.connection = connection;
    this.personalData = personalData;
  }

  async create(
    c: { token_id: string; operator_id: number; label: string | null; created_by: number | null },
  ): Promise<void> {
    await this.connection.getClient().query(sql`
      INSERT INTO auth.credentials (token_id, operator_id, label, created_by, created_at)
      VALUES (${c.token_id}::varchar, ${c.operator_id}::int, ${c.label}::varchar, ${c.created_by}::int, now())
    `);
  }

  async findByTokenIds(ids: string[]): Promise<Map<string, CredentialsMeta>> {
    if (!ids.length) return new Map();
    type Row = Omit<CredentialsMeta, "created_by_firstname" | "created_by_lastname"> & PersonalDataRow & {
      token_id: string;
      created_by: number | null;
    };
    const { rows } = await this.connection.getClient().query<Row>(sql`
      SELECT c.token_id, c.created_by, c.label, c.created_at, c.last_used_at,
        u.role AS created_by_role, ${this.personalData.columns()}
      FROM auth.credentials c
      LEFT JOIN auth.users u ON u._id = c.created_by
      LEFT JOIN ${raw(PERSONAL_DATA_TABLE)} pd ON pd.user_id = u._id
      WHERE c.token_id = ANY(${ids}::varchar[])
    `);
    return new Map(rows.map((row) => {
      const { firstname, lastname } = this.personalData.openTolerant(row.created_by, row);
      return [row.token_id, {
        label: row.label,
        created_at: row.created_at,
        last_used_at: row.last_used_at,
        created_by_firstname: firstname,
        created_by_lastname: lastname,
        created_by_role: row.created_by_role,
      }];
    }));
  }

  async delete(tokenIds: string[]): Promise<void> {
    if (!tokenIds.length) return;
    await this.connection.getClient().query(
      sql`DELETE FROM auth.credentials WHERE token_id = ANY(${tokenIds}::varchar[])`,
    );
  }

  // A key predating the table gets a row with no created_at
  async touch(token_id: string, operator_id: number): Promise<void> {
    await this.connection.getClient().query(sql`
      INSERT INTO auth.credentials (token_id, operator_id, last_used_at)
      VALUES (${token_id}::varchar, ${operator_id}::int, now())
      ON CONFLICT (token_id) DO UPDATE SET last_used_at = now()
    `);
  }
}
