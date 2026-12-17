import { KernelInterfaceResolver, provider } from "#/ilos/common/index.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import {
  type ParamsInterface as CompanyParamsInterface,
  type ResultInterface as CompanyResultInterface,
  signature as companyFindSignature,
} from "../../company/contracts/find.contract.ts";
import type { OperatorDbInterface } from "../contracts/common/interfaces/OperatorDbInterface.ts";
import {
  type OperatorRepositoryProviderInterface,
  OperatorRepositoryProviderInterfaceResolver,
} from "../interfaces/OperatorRepositoryProviderInterface.ts";

export class OperatorPgRepositoryProvider implements OperatorRepositoryProviderInterface {
  static readonly ilos = provider({
    identifier: OperatorRepositoryProviderInterfaceResolver,
  });
  static readonly inject = [PostgresConnection, KernelInterfaceResolver] as const;

  protected connection: PostgresConnection;
  protected kernel: KernelInterfaceResolver;
  public readonly table = "operator.operators";

  constructor(
    connection: PostgresConnection,
    kernel: KernelInterfaceResolver,
  ) {
    this.connection = connection;
    this.kernel = kernel;
  }

  async find(id: number): Promise<OperatorDbInterface | undefined> {
    const query = {
      text: `
        SELECT oo.* FROM ${this.table} oo
        WHERE oo._id = $1
        AND deleted_at IS NULL
        LIMIT 1
      `,
      values: [id],
    };

    const result = await this.connection.getClient().query(query);

    if (result.rowCount === 0) {
      return undefined;
    }

    const operator = result.rows[0];
    if (operator.siret) {
      operator.company = await this.kernel.call<
        CompanyParamsInterface,
        CompanyResultInterface
      >(
        companyFindSignature,
        { query: { siret: operator.siret } },
        {
          channel: { service: "operator" },
          call: { user: { permissions: ["common.company.find"] } },
        },
      );
    }

    return operator;
  }

  async findByUuid(uuid: string[]): Promise<{ _id: number; uuid: string }[]> {
    const result = await this.connection.getClient().query({
      text: `
        SELECT _id, uuid
        FROM ${this.table}
        WHERE uuid = ANY($1)
        AND deleted_at IS NULL
      `,
      values: [uuid],
    });

    return result.rowCount ? result.rows : [];
  }
}
