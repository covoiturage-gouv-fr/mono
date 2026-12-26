import { provider } from "#/ilos/common/index.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { raw } from "#/lib/pg/sql.ts";
import {
  PERSONAL_DATA_TABLE,
  PersonalDataProvider,
  type PersonalDataRow,
} from "#/pdc/providers/personal-data/PersonalDataProvider.ts";

export interface UserInterface {
  _id: number;
  // null : données personnelles effacées (RGPD)
  email: string | null;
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
  static readonly inject = [PostgresConnection, PersonalDataProvider] as const;

  protected connection: PostgresConnection;
  protected personalData: PersonalDataProvider;
  protected readonly table = "auth.users";

  constructor(connection: PostgresConnection, personalData: PersonalDataProvider) {
    this.connection = connection;
    this.personalData = personalData;
  }

  public async find(_id: number): Promise<UserInterface | null> {
    const { rows } = await this.connection.getClient().query<{ _id: number } & PersonalDataRow>(sql`
      SELECT u._id, ${this.personalData.columns()}
      FROM ${raw(this.table)} u
      LEFT JOIN ${raw(PERSONAL_DATA_TABLE)} pd ON pd.user_id = u._id
      WHERE u._id = ${_id}
    `);
    if (!rows.length) return null;
    const { email, firstname, lastname } = this.personalData.open(rows[0]);
    return { _id: rows[0]._id, email, fullname: [firstname, lastname].filter(Boolean).join(" ") };
  }
}
