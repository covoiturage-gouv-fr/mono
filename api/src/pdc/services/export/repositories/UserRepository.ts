import { provider } from "#/ilos/common/index.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { raw } from "#/lib/pg/sql.ts";

export interface UserInterface {
  _id: number;
  email: string;
  fullname: string;
}

export abstract class UserRepositoryInterfaceResolver {
  public async find(_id: number): Promise<UserInterface | null> {
    throw new Error("Not implemented");
  }
}

export class UserRepository {
  static readonly ilos = provider({
    identifier: UserRepositoryInterfaceResolver,
  });
  static readonly inject = [PostgresConnection] as const;

  protected connection: PostgresConnection;
  protected readonly table = "auth.users";

  constructor(connection: PostgresConnection) {
    this.connection = connection;
  }

  public async find(_id: number): Promise<UserInterface | null> {
    const { rows } = await this.connection.getClient().query<UserInterface>(sql`
      SELECT _id, email, CONCAT(firstname, ' ', lastname) as fullname
      FROM ${raw(this.table)}
      WHERE _id = ${_id}  
    `);

    return rows.length ? rows[0] : null;
  }
}
