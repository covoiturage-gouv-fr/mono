import { ConflictException, NotFoundException, provider } from "#/ilos/common/index.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { join, raw } from "#/lib/pg/sql.ts";
import { likeContains } from "#/lib/pg/likeContains.ts";
import type { OperatorResult } from "#/pdc/services/dashboard/actions/operators/OperatorsAction.ts";
import {
  type CreateOperatorDataInterface,
  type CreateOperatorResultInterface,
  type DeleteOperatorParamsInterface,
  type DeleteOperatorResultInterface,
  type OperatorsParamsInterface,
  type OperatorsRepositoryInterface,
  OperatorsRepositoryInterfaceResolver,
  type OperatorsResultInterface,
  type UpdateOperatorDataInterface,
  type UpdateOperatorResultInterface,
} from "../interfaces/OperatorsRepositoryInterface.ts";

export class OperatorsRepository implements OperatorsRepositoryInterface {
  static readonly ilos = provider({
    identifier: OperatorsRepositoryInterfaceResolver,
  });
  static readonly inject = [PostgresConnection] as const;

  private pgConnection: PostgresConnection;
  private readonly table = "operator.operators";

  constructor(pgConnection: PostgresConnection) {
    this.pgConnection = pgConnection;
  }

  async getOperators(
    params: OperatorsParamsInterface,
  ): Promise<OperatorsResultInterface> {
    const filters = [sql`deleted_at is null`];
    if (params.id) {
      filters.push(sql`_id=${params.id}`);
    }
    if (params.search) {
      const pattern = likeContains(params.search);
      filters.push(sql`(name ILIKE ${pattern} ESCAPE '\\' OR SIRET ILIKE ${pattern} ESCAPE '\\')`);
    }
    const limit = params.limit || 100;
    const page = params.page || 1;
    const offset = (page - 1) * limit;
    const query = sql`
      SELECT 
        _id as id,
        name,
        siret
      FROM ${raw(this.table)}
      WHERE ${join(filters, " AND ")}
      ORDER BY _id
      LIMIT ${limit} OFFSET ${offset}
    `;
    const { rows } = await this.pgConnection.getClient().query<OperatorResult>(query);
    // Calcul du nombre total d'éléments
    const countQuery = sql`
      SELECT COUNT(*) as total
      FROM ${raw(this.table)}
      WHERE ${join(filters, " AND ")}
    `;
    const countResponse = await this.pgConnection.getClient().query<{ total: number }>(countQuery);
    const total = countResponse.rows[0].total;
    return {
      meta: {
        total,
        page: page,
        totalPages: Math.ceil(total / limit),
      },
      data: rows,
    };
  }

  async getOperatorById(id: number): Promise<OperatorResult | null> {
    const query = sql`
      SELECT
        _id as id,
        name,
        siret
      FROM ${raw(this.table)}
      WHERE _id = ${id} AND deleted_at IS NULL
    `;
    const { rows } = await this.pgConnection.getClient().query<OperatorResult>(query);
    return rows.length > 0 ? rows[0] : null;
  }

  async createOperator(
    data: CreateOperatorDataInterface,
  ): Promise<CreateOperatorResultInterface> {
    // Contrôle applicatif : des SIRET en double peuvent exister en base, une contrainte unique n'est pas posée.
    const query = sql`
      INSERT INTO ${raw(this.table)} (name, siret)
      SELECT ${data.name}, ${data.siret}::varchar
      WHERE NOT EXISTS (
        SELECT 1 FROM ${raw(this.table)} WHERE siret = ${data.siret} AND deleted_at IS NULL
      )
      RETURNING _id as id, created_at, name, siret
    `;
    const { rows } = await this.pgConnection.getClient().query<{ id: number }>(query);
    if (rows.length !== 1) {
      throw new ConflictException(`Un opérateur actif porte déjà le SIRET ${data.siret}`, { type: "about:blank" });
    }
    return {
      success: true,
      message: `Operator ${JSON.stringify(rows[0])} created`,
      id: rows[0].id,
    };
  }

  async deleteOperator(
    params: DeleteOperatorParamsInterface,
  ): Promise<DeleteOperatorResultInterface> {
    const query = sql`
      UPDATE ${raw(this.table)}
      SET deleted_at = NOW()
      WHERE _id = ${params.id} AND deleted_at IS NULL
      RETURNING _id
    `;
    const { rows } = await this.pgConnection.getClient().query(query);
    if (rows.length !== 1) {
      throw new NotFoundException(`operator not found: (${params.id})`);
    }
    return { success: true, message: `Operator ${params.id} deleted` };
  }

  async updateOperator(
    data: UpdateOperatorDataInterface,
  ): Promise<UpdateOperatorResultInterface> {
    const siret = data.siret !== undefined ? sql`siret = ${data.siret},` : sql``;
    const query = sql`
      UPDATE ${raw(this.table)}
      SET
        ${siret}
        name = ${data.name},
        updated_at = now()
      WHERE _id = ${data.id} AND deleted_at IS NULL
      RETURNING _id, updated_at, name, siret
    `;
    const { rows } = await this.pgConnection.getClient().query(query);
    if (rows.length !== 1) {
      throw new NotFoundException(`operator not found: (${data.id})`);
    }
    return {
      success: true,
      message: `Operator ${JSON.stringify(rows[0])} updated`,
    };
  }
}
