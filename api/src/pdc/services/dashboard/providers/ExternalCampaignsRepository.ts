import { PostgresError } from "dep:postgres";
import { ConflictException, NotFoundException, provider } from "@/ilos/common/index.ts";
import { DenoPostgresConnection } from "@/ilos/connection-postgres/index.ts";
import sql, { join, raw } from "@/lib/pg/sql.ts";
import {
  type CreateExternalCampaign,
  LIMITS,
  type UpdateExternalCampaign,
} from "@/pdc/services/dashboard/dto/ExternalCampaigns.ts";
import {
  TerritoryGroupShape,
  toCampaignTerritory,
} from "@/pdc/services/dashboard/helpers/externalCampaignTerritory.ts";
import {
  ExternalCampaignAuthor,
  ExternalCampaignRow,
  ExternalCampaignsFilter,
  ExternalCampaignsRepositoryInterface,
  ExternalCampaignsRepositoryInterfaceResolver,
  ResolvedTerritory,
} from "@/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";

const COLUMNS = [
  "territory_type",
  "territory_code",
  "territory_label",
  "operator_ids",
  "premiere_campagne",
  "date_debut",
  "date_fin",
  "budget_incitations",
  "conducteur_montant_min_par_passager",
  "conducteur_montant_max_par_passager",
  "conducteur_montant_max_par_mois",
  "conducteur_trajets_max_par_mois",
  "passager_gratuite",
  "passager_eligible_gratuite",
  "passager_reduction_ticket",
  "passager_eligibilite_reduction",
  "passager_montant_ticket",
  "passager_trajets_max_par_mois",
  "zone_sens_des_trajets",
  "zone_exclusion",
  "zone_exclusion_liste",
  "autre_exclusion",
  "trajet_distance_min",
  "trajet_distance_max",
  "trajet_classe_preuve",
  "lien_page_collectivite",
  "autres_informations",
] as const satisfies readonly (keyof CreateExternalCampaign)[];

const UNIQUE_VIOLATION = "23505";
const VALIDATED_KEY = "external_validated_territory_start_key";
const DUPLICATE_AUTHOR = "Vous avez déjà déclaré une campagne pour ce territoire à cette date de début";
const QUOTA_REACHED =
  `Vous avez atteint la limite de ${LIMITS.campagnesParAuteur} campagnes déclarées : supprimez-en une avant d'en créer une nouvelle`;
const STALE_CAMPAIGN = "La campagne a été modifiée depuis votre lecture, rechargez-la";
const ALREADY_VALIDATED = "La campagne est déjà validée";
const DUPLICATE_VALIDATED = "Une campagne validée existe déjà pour ce territoire à cette date de début";

@provider({
  identifier: ExternalCampaignsRepositoryInterfaceResolver,
})
export class ExternalCampaignsRepository implements ExternalCampaignsRepositoryInterface {
  private readonly table = raw("policy.external");

  constructor(private pgConnection: DenoPostgresConnection) {}

  async list(params: ExternalCampaignsFilter): Promise<ExternalCampaignRow[]> {
    const filters = [sql`deleted_at IS NULL`];
    if (params.operator_id !== undefined) filters.push(sql`operator_ids @> ARRAY[${params.operator_id}]::int[]`);
    if (params.uuid !== undefined) filters.push(sql`uuid = ${params.uuid}`);
    if (params.territory) {
      const { id, resolved } = params.territory;
      filters.push(
        resolved
          ? sql`(created_by_territory_id = ${id} OR (territory_type = ${resolved.territory_type} AND territory_code = ${resolved.territory_code}))`
          : sql`created_by_territory_id = ${id}`,
      );
    }
    return this.pgConnection.query<ExternalCampaignRow>(sql`
      SELECT
        uuid,
        ${raw(COLUMNS.filter((c) => !c.startsWith("date_")).join(", "))},
        date_debut::text AS date_debut,
        date_fin::text AS date_fin,
        created_by_operator_id,
        created_by_territory_id,
        status,
        validated_at,
        created_at,
        updated_at
      FROM ${this.table}
      WHERE ${join(filters, " AND ")}
      ORDER BY date_debut DESC, uuid
      ${params.limit === undefined ? sql`` : sql`LIMIT ${params.limit} OFFSET ${params.offset ?? 0}`}
    `);
  }

  async find(uuid: string): Promise<ExternalCampaignRow | null> {
    const [row] = await this.list({ uuid });
    return row ?? null;
  }

  // Quota par auteur compté dans l'INSERT lui-même ; l'équipe RPC (aucun auteur) n'en a pas.
  async create(data: CreateExternalCampaign, author: ExternalCampaignAuthor): Promise<{ uuid: string }> {
    const hasQuota = author.operator_id !== null || author.territory_id !== null;
    const underQuota = hasQuota
      ? sql`(
          SELECT count(*) FROM ${this.table}
          WHERE deleted_at IS NULL
            AND created_by_operator_id IS NOT DISTINCT FROM ${author.operator_id}::int
            AND created_by_territory_id IS NOT DISTINCT FROM ${author.territory_id}::int
        ) < ${LIMITS.campagnesParAuteur}::int`
      : sql`true`;
    const rows = await this.unique(() =>
      this.pgConnection.query<{ uuid: string }>(sql`
        INSERT INTO ${this.table} (${raw(COLUMNS.join(", "))}, created_by_operator_id, created_by_territory_id)
        SELECT ${join(COLUMNS.map((c) => sql`${data[c]}`))}, ${author.operator_id}, ${author.territory_id}
        WHERE ${underQuota}
        RETURNING uuid
      `)
    );
    if (rows.length !== 1) throw new ConflictException(QUOTA_REACHED);
    return rows[0];
  }

  // Repasse en brouillon seulement si le contenu change ; un PUT identique laisse la validation intacte.
  async update(data: UpdateExternalCampaign): Promise<void> {
    const assignments = COLUMNS.map((c) => sql`${raw(c)} = ${data[c]}`);
    const changed = sql`(${raw(COLUMNS.join(", "))}) IS DISTINCT FROM (${join(COLUMNS.map((c) => sql`${data[c]}`))})`;
    const rows = await this.unique(() =>
      this.pgConnection.query(sql`
        UPDATE ${this.table}
        SET ${join(assignments)},
          status = CASE WHEN ${changed} THEN 'draft' ELSE status END,
          validated_at = CASE WHEN ${changed} THEN NULL ELSE validated_at END,
          validated_by = CASE WHEN ${changed} THEN NULL ELSE validated_by END,
          updated_at = CASE WHEN ${changed} THEN now() ELSE updated_at END
        WHERE uuid = ${data.uuid} AND deleted_at IS NULL
        RETURNING _id
      `)
    );
    if (rows.length !== 1) throw new NotFoundException(`external campaign not found: (${data.uuid})`);
  }

  async delete(uuid: string): Promise<void> {
    const rows = await this.pgConnection.query(sql`
      UPDATE ${this.table} SET deleted_at = now() WHERE uuid = ${uuid} AND deleted_at IS NULL RETURNING _id
    `);
    if (rows.length !== 1) throw new NotFoundException(`external campaign not found: (${uuid})`);
  }

  // Verrou optimiste : updated_at est celui lu par l'admin (ms, Postgres garde les µs).
  async validate(uuid: string, updatedAt: string, userId: number | null): Promise<void> {
    const rows = await this.unique(() =>
      this.pgConnection.query(sql`
        UPDATE ${this.table}
        SET status = 'validated', validated_at = now(), validated_by = ${userId}, updated_at = now()
        WHERE uuid = ${uuid} AND deleted_at IS NULL AND status = 'draft'
          AND date_trunc('milliseconds', updated_at) = ${updatedAt}::timestamptz
        RETURNING _id
      `)
    );
    if (rows.length === 1) return;
    const current = await this.find(uuid);
    if (!current) throw new NotFoundException(`external campaign not found: (${uuid})`);
    throw new ConflictException(current.status === "validated" ? ALREADY_VALIDATED : STALE_CAMPAIGN);
  }

  async resolveTerritory(territoryId: number): Promise<ResolvedTerritory | null> {
    const [row] = await this.pgConnection.query<TerritoryGroupShape & { found: boolean }>(sql`
      SELECT
        true AS found,
        tg.name,
        EXISTS (SELECT 1 FROM territory.territory_perimeters p WHERE p.territory_id = tg._id) AS has_versions,
        coalesce(
          (SELECT json_agg(json_build_object('type', s.selector_type, 'value', s.selector_value))
           FROM territory.territory_group_selector s WHERE s.territory_group_id = tg._id),
          '[]'::json
        ) AS selectors
      FROM territory.territory_group tg
      WHERE tg._id = ${territoryId} AND tg.deleted_at IS NULL
    `);
    return row ? toCampaignTerritory(territoryId, row) : null;
  }

  private async unique<T>(run: () => Promise<T>): Promise<T> {
    try {
      return await run();
    } catch (e) {
      if (e instanceof PostgresError && e.fields.code === UNIQUE_VIOLATION) {
        throw new ConflictException(e.fields.constraint === VALIDATED_KEY ? DUPLICATE_VALIDATED : DUPLICATE_AUTHOR);
      }
      throw e;
    }
  }
}
