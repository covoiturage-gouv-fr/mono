import { provider } from "#/ilos/common/index.ts";
import { PostgresConnection, rollback } from "#/ilos/connection-postgres/index.ts";
import sql, { raw } from "#/lib/pg/sql.ts";

// Périmètre autorisé d'un utilisateur (operator_id XOR territory_id).
export type UserScope = {
  operator_id?: number;
  territory_id?: number;
  label: string;
  siret?: string;
};

// Scope par défaut : identifiants seuls, pour seeder le contexte actif au login.
export type DefaultScope = { operator_id?: number; territory_id?: number };

type ScopeRow = {
  operator_id: number | null;
  territory_id: number | null;
  label: string | null;
  siret: string | null;
};

export class UserScopeRepository {
  static readonly ilos = provider();
  static readonly inject = [PostgresConnection] as const;

  protected denoConnection: PostgresConnection;
  public readonly table = "auth.user_scopes";
  public readonly territoryTable = "territory.territory_group";
  public readonly operatorTable = "operator.operators";
  public readonly companyTable = "company.companies";

  constructor(denoConnection: PostgresConnection) {
    this.denoConnection = denoConnection;
  }

  // Liste des périmètres autorisés, défaut en tête, avec libellé/SIRET d'affichage.
  async findByUser(userId: number): Promise<UserScope[]> {
    const { rows } = await this.denoConnection.getClient().query<ScopeRow>(sql`
      SELECT
        us.operator_id,
        us.territory_id,
        COALESCE(o.name, t.name) AS label,
        COALESCE(o.siret, c.siret) AS siret
      FROM ${raw(this.table)} us
      LEFT JOIN ${raw(this.operatorTable)} o ON o._id = us.operator_id AND o.deleted_at IS NULL
      LEFT JOIN ${raw(this.territoryTable)} t ON t._id = us.territory_id AND t.deleted_at IS NULL
      LEFT JOIN ${raw(this.companyTable)} c ON c._id = t.company_id
      WHERE us.user_id = ${userId} AND (o._id IS NOT NULL OR t._id IS NOT NULL)
      ORDER BY us.is_default DESC, us._id ASC
    `);

    return rows.map((r) => this.toScope(r));
  }

  // Scope par défaut (is_default), fallback MIN(_id) ; ignore les organismes supprimés.
  async findDefault(userId: number): Promise<DefaultScope | null> {
    const { rows } = await this.denoConnection.getClient().query<
      { operator_id: number | null; territory_id: number | null }
    >(sql`
      SELECT us.operator_id, us.territory_id
      FROM ${raw(this.table)} us
      LEFT JOIN ${raw(this.operatorTable)} o ON o._id = us.operator_id AND o.deleted_at IS NULL
      LEFT JOIN ${raw(this.territoryTable)} t ON t._id = us.territory_id AND t.deleted_at IS NULL
      WHERE us.user_id = ${userId} AND (o._id IS NOT NULL OR t._id IS NOT NULL)
      ORDER BY us.is_default DESC, us._id ASC
      LIMIT 1
    `);
    if (!rows.length) return null;
    return this.toDefault(rows[0]);
  }

  // Revalidation de la bascule : match strict sur territory_id (jamais operator_id → anti-IDOR).
  async userHasTerritory(userId: number, territoryId: number): Promise<boolean> {
    const { rows } = await this.denoConnection.getClient().query<{ one: number }>(sql`
      SELECT 1 AS one
      FROM ${raw(this.table)} us
      JOIN ${raw(this.territoryTable)} t ON t._id = us.territory_id AND t.deleted_at IS NULL
      WHERE us.user_id = ${userId} AND us.territory_id = ${territoryId}
      LIMIT 1
    `);
    return rows.length > 0;
  }

  // Même contrôle côté opérateur (scope 1:1) : le compte cible relève-t-il de cet opérateur ?
  async userHasOperator(userId: number, operatorId: number): Promise<boolean> {
    const { rows } = await this.denoConnection.getClient().query<{ one: number }>(sql`
      SELECT 1 AS one
      FROM ${raw(this.table)} us
      JOIN ${raw(this.operatorTable)} o ON o._id = us.operator_id AND o.deleted_at IS NULL
      WHERE us.user_id = ${userId} AND us.operator_id = ${operatorId}
      LIMIT 1
    `);
    return rows.length > 0;
  }

  // Comptes rattachés à un organisme (supprimé ou non) : sert à fermer leurs sessions.
  async userIdsByOperator(operatorId: number): Promise<number[]> {
    const { rows } = await this.denoConnection.getClient().query<{ user_id: number }>(sql`
      SELECT user_id FROM ${raw(this.table)} WHERE operator_id = ${operatorId}
    `);
    return rows.map((r) => r.user_id);
  }

  async userIdsByTerritory(territoryId: number): Promise<number[]> {
    const { rows } = await this.denoConnection.getClient().query<{ user_id: number }>(sql`
      SELECT user_id FROM ${raw(this.table)} WHERE territory_id = ${territoryId}
    `);
    return rows.map((r) => r.user_id);
  }

  // Ajoute un territoire ; si défaut, dégrade l'ancien défaut dans la même transaction.
  async addTerritory(userId: number, territoryId: number, isDefault = false): Promise<void> {
    if (!isDefault) {
      await this.denoConnection.getClient().query(sql`
        INSERT INTO ${raw(this.table)} (user_id, territory_id, is_default)
        VALUES (${userId}, ${territoryId}, false)
      `);
      return;
    }

    const client = await this.denoConnection.getClient().connect();
    let failure: Error | undefined;
    try {
      await client.query("BEGIN");
      await client.query({
        text: `UPDATE ${this.table} SET is_default = false WHERE user_id = $1 AND is_default`,
        values: [userId],
      });
      await client.query({
        text: `INSERT INTO ${this.table} (user_id, territory_id, is_default) VALUES ($1, $2, true)`,
        values: [userId, territoryId],
      });
      await client.query("COMMIT");
    } catch (e) {
      failure = await rollback(client);
      throw e;
    } finally {
      client.release(failure);
    }
  }

  // Attribue l'unique opérateur (1:1) comme scope par défaut.
  async setOperator(userId: number, operatorId: number): Promise<void> {
    await this.denoConnection.getClient().query(sql`
      INSERT INTO ${raw(this.table)} (user_id, operator_id, is_default)
      VALUES (${userId}, ${operatorId}, true)
    `);
  }

  // Retire un territoire ; promeut MIN(_id) si le défaut partait ; refuse le dernier scope.
  async removeTerritory(userId: number, territoryId: number): Promise<void> {
    const client = await this.denoConnection.getClient().connect();
    let failure: Error | undefined;
    try {
      await client.query("BEGIN");

      const { rows: targets } = await client.query<{ _id: number; is_default: boolean }>({
        text: `SELECT _id, is_default FROM ${this.table} WHERE user_id = $1 AND territory_id = $2 FOR UPDATE`,
        values: [userId, territoryId],
      });
      if (!targets.length) {
        await client.query("ROLLBACK");
        return;
      }

      const { rows: counts } = await client.query<{ n: number }>({
        text: `SELECT count(*)::int AS n FROM ${this.table} WHERE user_id = $1`,
        values: [userId],
      });
      if (counts[0].n <= 1) {
        throw new Error("Impossible de retirer le dernier périmètre d'un utilisateur");
      }

      await client.query({
        text: `DELETE FROM ${this.table} WHERE _id = $1`,
        values: [targets[0]._id],
      });

      if (targets[0].is_default) {
        await client.query({
          text:
            `UPDATE ${this.table} SET is_default = true WHERE _id = (SELECT MIN(_id) FROM ${this.table} WHERE user_id = $1)`,
          values: [userId],
        });
      }

      await client.query("COMMIT");
    } catch (e) {
      failure = await rollback(client);
      throw e;
    } finally {
      client.release(failure);
    }
  }

  private toDefault(r: { operator_id: number | null; territory_id: number | null }): DefaultScope {
    return r.operator_id !== null ? { operator_id: r.operator_id } : { territory_id: r.territory_id as number };
  }

  private toScope(r: ScopeRow): UserScope {
    const base = this.toDefault(r) as UserScope;
    base.label = r.label ?? "";
    if (r.siret !== null) base.siret = r.siret;
    return base;
  }
}
