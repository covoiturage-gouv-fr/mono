import { provider } from "#/ilos/common/index.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { raw } from "#/lib/pg/sql.ts";
import {
  type TerritoriesRepositoryInterface,
  TerritoriesRepositoryInterfaceResolver,
  type TerritoryWithSiret,
} from "../interfaces/TerritoriesRepositoryInterface.ts";

export class TerritoriesRepository implements TerritoriesRepositoryInterface {
  static readonly ilos = provider({
    identifier: TerritoriesRepositoryInterfaceResolver,
  });
  static readonly inject = [PostgresConnection] as const;

  private pgConnection: PostgresConnection;
  private readonly table = "territory.territory_group";
  private readonly companyTable = "company.companies";

  constructor(pgConnection: PostgresConnection) {
    this.pgConnection = pgConnection;
  }

  async getTerritoryById(id: number): Promise<TerritoryWithSiret | null> {
    const query = sql`
      SELECT
        tg._id as id,
        tg.name,
        c.siret
      FROM ${raw(this.table)} tg
      LEFT JOIN ${raw(this.companyTable)} c ON c._id = tg.company_id
      WHERE tg._id = ${id} AND tg.deleted_at IS NULL
    `;
    const { rows } = await this.pgConnection.getClient().query<TerritoryWithSiret>(query);
    return rows.length > 0 ? rows[0] : null;
  }
}
