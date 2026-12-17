import type { CampaignResult } from "../actions/CampaignsAction.ts";
import { NotFoundException, provider } from "#/ilos/common/index.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import sql, { join, raw } from "#/lib/pg/sql.ts";
import {
  APDFNameProvider,
  BucketName,
  type S3Object,
  type S3ObjectList,
  S3StorageProvider,
} from "#/pdc/providers/storage/index.ts";
import {
  type CampaignApdfResultInterface,
  type CampaignsParamsInterface,
  type CampaignsRepositoryInterface,
  CampaignsRepositoryInterfaceResolver,
  type CampaignsResultInterface,
  type ScopedCampaignApdfParams,
} from "../interfaces/CampaignsRepositoryInterface.ts";

const log = taggedLogger("[apdf]");

export class CampaignsRepository implements CampaignsRepositoryInterface {
  static readonly ilos = provider({
    identifier: CampaignsRepositoryInterfaceResolver,
  });
  static readonly inject = [PostgresConnection, S3StorageProvider, APDFNameProvider] as const;

  private pgConnection: PostgresConnection;
  private s3StorageProvider: S3StorageProvider;
  private APDFNameProvider: APDFNameProvider;
  private readonly table = "policy.policies";
  private readonly tableIncentives = "policy.incentives";
  private readonly tableTerritory = "territory.territory_group";
  private bucket: BucketName = BucketName.APDF;

  constructor(
    pgConnection: PostgresConnection,
    s3StorageProvider: S3StorageProvider,
    APDFNameProvider: APDFNameProvider,
  ) {
    this.pgConnection = pgConnection;
    this.s3StorageProvider = s3StorageProvider;
    this.APDFNameProvider = APDFNameProvider;
  }

  async getCampaigns(
    params: CampaignsParamsInterface,
  ): Promise<CampaignsResultInterface> {
    const filters = [sql`a.deleted_at IS NULL`];
    if (params.operator_id) {
      filters.push(sql`a.status <> 'draft'`);
    }
    if (params.territory_id) {
      filters.push(sql`a.territory_id = ${params.territory_id}`);
    }
    if (params.operator_id) {
      filters.push(sql`c.operator_id = ${params.operator_id}`);
    }
    const limit = params.limit || 25;
    const page = params.page || 1;
    const offset = (page - 1) * limit;
    const query = sql`
      SELECT ${params.operator_id ? sql`DISTINCT` : sql``}
        a._id AS id,
        to_char(a.start_date, 'YYYY-MM-DD') AS start_date,
        to_char(a.end_date, 'YYYY-MM-DD') AS end_date,
        a.territory_id,
        b.name as territory_name,
        a.name,
        a.description,
        a.unit,
        a.status,
        a.handler,
        a.incentive_sum,
        a.max_amount 
      FROM ${raw(this.table)} a
      LEFT JOIN ${raw(this.tableTerritory)} b on a.territory_id = b._id
      ${params.operator_id ? sql`LEFT JOIN ${raw(this.tableIncentives)} c on a._id = c.policy_id` : sql``}
      ${filters.length > 0 ? sql`WHERE ${join(filters, ` AND `)}` : sql``}
      ORDER BY 9, 2 desc
      LIMIT ${limit} OFFSET ${offset} 
    `;
    const { rows } = await this.pgConnection.getClient().query<CampaignResult>(query);
    const countQuery = sql`
      SELECT ${params.operator_id ? sql`COUNT(DISTINCT a._id) as total` : sql`COUNT(*) as total`}
      FROM ${raw(this.table)} a
      LEFT JOIN ${raw(this.tableTerritory)} b on a.territory_id = b._id
      ${params.operator_id ? sql`LEFT JOIN ${raw(this.tableIncentives)} c on a._id = c.policy_id` : sql``}
      ${filters.length > 0 ? sql`WHERE ${join(filters, ` AND `)}` : sql``}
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

  /**
   * Appels de fonds d'une campagne, restreints au périmètre de l'appelant.
   *
   * Rien ne reliait la campagne demandée à l'appelant : n'importe quel détenteur de la permission
   * obtenait les URL signées de toutes les campagnes, tous opérateurs confondus.
   */
  async getCampaignApdf(
    params: ScopedCampaignApdfParams,
  ): Promise<CampaignApdfResultInterface> {
    try {
      await this.assertCampaignInScope(params);

      // Préfixe terminé par « / » : sans lui, la campagne 1 remonte aussi 10/, 100/...
      const list = await this.s3StorageProvider.list(
        this.bucket,
        `${params.campaign_id}/`,
      );
      const files = list.filter((obj) => obj.size > 0);
      return await this.enrichApdf(this.ownedByCaller(files, params.operator_id));
    } catch (e) {
      log.error("find by campaign failed", { campaign_id: params.campaign_id, error: errorCode(e) });
      throw e;
    }
  }

  // Un appelant opérateur ne voit que ses propres fichiers (l'opérateur est encodé dans la clé).
  private ownedByCaller(list: S3ObjectList, operatorId?: number): S3ObjectList {
    if (!operatorId) return list;
    return list.filter((o: S3Object) => {
      try {
        return this.APDFNameProvider.parse(o.key).operator_id === operatorId;
      } catch (_e) {
        // Clé non conforme : on ne peut pas prouver l'appartenance, donc on ne la rend pas.
        return false;
      }
    });
  }

  // Un appelant territoire ne consulte que les campagnes de son territoire.
  private async assertCampaignInScope(params: ScopedCampaignApdfParams): Promise<void> {
    if (!params.territory_id) return;

    const { rows } = await this.pgConnection.getClient().query<{ one: number }>(sql`
      SELECT 1 AS one
      FROM ${raw(this.table)}
      WHERE _id = ${params.campaign_id} AND territory_id = ${params.territory_id}
      LIMIT 1
    `);
    if (!rows.length) throw new NotFoundException();
  }

  async enrichApdf(list: S3ObjectList): Promise<CampaignApdfResultInterface> {
    return Promise.all(
      list.map(async (o: S3Object) => ({
        ...this.APDFNameProvider.parse(o.key),
        signed_url: await this.s3StorageProvider.getSignedUrl(
          this.bucket,
          o.key,
          S3StorageProvider.TEN_MINUTES,
        ),
        key: o.key,
        size: o.size,
      })),
    );
  }
}
