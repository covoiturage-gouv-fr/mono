import { KernelInterfaceResolver, provider } from "#/ilos/common/index.ts";
import { LegacyPostgresConnection } from "#/ilos/connection-postgres/index.ts";
import { Buffer } from "node:buffer";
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
  static readonly inject = [LegacyPostgresConnection, KernelInterfaceResolver] as const;

  protected connection: LegacyPostgresConnection;
  protected kernel: KernelInterfaceResolver;
  public readonly table = "operator.operators";

  constructor(
    connection: LegacyPostgresConnection,
    kernel: KernelInterfaceResolver,
  ) {
    this.connection = connection;
    this.kernel = kernel;
  }

  async find(id: number, withThumbnail = false): Promise<OperatorDbInterface | undefined> {
    const selectThumbnail = withThumbnail ? ", encode(ot.data, 'hex')::text AS thumbnail" : "";
    const joinThumbnail = withThumbnail ? " LEFT JOIN operator.thumbnails ot ON oo._id = ot.operator_id" : "";

    const query = {
      text: `
        SELECT oo.* ${selectThumbnail} FROM ${this.table} oo
        ${joinThumbnail}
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

    if (withThumbnail && operator.thumbnail) {
      operator.thumbnail = this.hexToB64(operator.thumbnail);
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

  private hexToB64(hex: string): string {
    return Buffer.from(hex, "hex").toString("base64");
  }
}
