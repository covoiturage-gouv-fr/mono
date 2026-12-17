import { provider } from "#/ilos/common/meta.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql from "#/lib/pg/sql.ts";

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
  static readonly inject = [PostgresConnection] as const;

  protected connection: PostgresConnection;
  constructor(connection: PostgresConnection) {
    this.connection = connection;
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
    const { rows } = await this.connection.getClient().query<CredentialsMeta & { token_id: string }>(sql`
      SELECT c.token_id, c.label, c.created_at, c.last_used_at,
        u.firstname AS created_by_firstname, u.lastname AS created_by_lastname,
        u.role AS created_by_role
      FROM auth.credentials c
      LEFT JOIN auth.users u ON u._id = c.created_by
      WHERE c.token_id = ANY(${ids}::varchar[])
    `);
    return new Map(rows.map(({ token_id, ...meta }) => [token_id, meta]));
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
