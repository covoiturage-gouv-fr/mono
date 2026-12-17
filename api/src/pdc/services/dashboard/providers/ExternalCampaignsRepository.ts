import pg from "pg";
import { ConflictException, NotFoundException, provider, ServiceUnavailableException } from "#/ilos/common/index.ts";
import { PostgresConnection, queryWithTimeout } from "#/ilos/connection-postgres/index.ts";
import sql, { join, raw, type Sql } from "#/lib/pg/sql.ts";
import { LIMITS } from "#/pdc/services/dashboard/dto/ExternalCampaigns.ts";
import {
  type TerritoryGroupShape,
  toCampaignTerritory,
} from "#/pdc/services/dashboard/helpers/externalCampaignTerritory.ts";
import {
  isStatementTimeout,
  PERIMETER_COLUMN,
  SEARCH_TIMEOUT_MS,
  type TerritorySearch,
  territorySearchQuery,
} from "#/pdc/services/dashboard/helpers/externalCampaignTerritorySearch.ts";
import {
  type ExternalCampaignActor,
  type ExternalCampaignInput,
  type ExternalCampaignRow,
  type ExternalCampaignsFilter,
  type ExternalCampaignsRepositoryInterface,
  ExternalCampaignsRepositoryInterfaceResolver,
  type ExternalCampaignStatus,
  type ResolvedTerritory,
  type TerritorySearchResult,
} from "#/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";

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
] as const satisfies readonly (keyof ExternalCampaignInput)[];

const UNIQUE_VIOLATION = "23505";
const VALIDATED_KEY = "external_validated_territory_start_key";
const NOT_FOUND = "Campagne introuvable";
const DUPLICATE_AUTHOR = "Vous avez déjà déclaré une campagne pour ce territoire à cette date de début";
const QUOTA_REACHED =
  `Vous avez atteint la limite de ${LIMITS.campagnesParAuteur} campagnes déclarées : supprimez-en une avant d'en créer une nouvelle`;
const STALE_CAMPAIGN = "La campagne a été modifiée depuis votre lecture, rechargez-la";
const DUPLICATE_VALIDATED = "Une campagne validée existe déjà pour ce territoire à cette date de début";
const PUBLISHED = "Campagne publiée : contactez l'équipe RPC pour la modifier";
const NOT_VALIDATED = "La campagne doit être validée avant d'être publiée";
// Message du 409 quand la transition échoue : statut courant -> message, sinon la campagne a changé depuis la lecture.
const TRANSITION_CONFLICT: Record<"validate" | "reject" | "publish", Partial<Record<ExternalCampaignStatus, string>>> =
  {
    validate: {
      validated: "La campagne est déjà validée",
      published: "La campagne est déjà validée",
      rejected: "La campagne est refusée : l'auteur doit la corriger avant validation",
    },
    reject: {
      rejected: "La campagne est déjà refusée",
      validated: "La campagne est déjà validée : elle ne peut plus être refusée",
      published: "La campagne est déjà validée : elle ne peut plus être refusée",
    },
    publish: {
      published: "La campagne est déjà publiée",
      draft: NOT_VALIDATED,
      rejected: NOT_VALIDATED,
    },
  };

export class ExternalCampaignsRepository implements ExternalCampaignsRepositoryInterface {
  static readonly ilos = provider({
    identifier: ExternalCampaignsRepositoryInterfaceResolver,
  });
  static readonly inject = [PostgresConnection] as const;

  private pgConnection: PostgresConnection;
  private readonly table = raw("policy.external");

  constructor(pgConnection: PostgresConnection) {
    this.pgConnection = pgConnection;
  }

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
    const { rows } = await this.pgConnection.getClient().query<ExternalCampaignRow>(sql`
      SELECT
        uuid,
        ${raw(COLUMNS.filter((c) => !c.startsWith("date_")).join(", "))},
        date_debut::text AS date_debut,
        date_fin::text AS date_fin,
        created_by_operator_id,
        created_by_territory_id,
        created_by_user_id,
        updated_by_user_id,
        updated_by_operator_id,
        updated_by_territory_id,
        status,
        validated_at,
        validated_by,
        rejected_at,
        rejected_by,
        rejection_reason,
        published_at,
        published_by,
        created_at,
        updated_at
      FROM ${this.table}
      WHERE ${join(filters, " AND ")}
      ORDER BY date_debut DESC, uuid
      ${params.limit === undefined ? sql`` : sql`LIMIT ${params.limit} OFFSET ${params.offset ?? 0}`}
    `);
    return rows;
  }

  async find(uuid: string): Promise<ExternalCampaignRow | null> {
    const [row] = await this.list({ uuid });
    return row ?? null;
  }

  // Quota par auteur compté dans l'INSERT lui-même ; l'équipe RPC (aucun auteur) n'en a pas.
  async create(data: ExternalCampaignInput, author: ExternalCampaignActor): Promise<{ uuid: string }> {
    const hasQuota = author.operator_id !== null || author.territory_id !== null;
    const underQuota = hasQuota
      ? sql`(
          SELECT count(*) FROM ${this.table}
          WHERE deleted_at IS NULL
            AND created_by_operator_id IS NOT DISTINCT FROM ${author.operator_id}::int
            AND created_by_territory_id IS NOT DISTINCT FROM ${author.territory_id}::int
        ) < ${LIMITS.campagnesParAuteur}::int`
      : sql`true`;
    const { rows } = await this.unique(() =>
      this.pgConnection.getClient().query<{ uuid: string }>(sql`
        INSERT INTO ${this.table} (
          ${raw(COLUMNS.join(", "))}, created_by_operator_id, created_by_territory_id, created_by_user_id
        )
        SELECT
          ${join(COLUMNS.map((c) => sql`${data[c]}`))},
          ${author.operator_id}::int, ${author.territory_id}::int, ${author.user_id}::int
        WHERE ${underQuota}
        RETURNING uuid
      `)
    );
    if (rows.length !== 1) throw new ConflictException(QUOTA_REACHED, { type: "quota-reached" });
    return rows[0];
  }

  // Repasse en brouillon si le contenu change ; un PUT identique laisse la validation intacte.
  // Une campagne refusée repasse toujours en brouillon (resoumission) et perd son motif ; une publiée garde son statut.
  async update(
    data: ExternalCampaignInput & { uuid: string },
    actor: ExternalCampaignActor,
    allowPublished: boolean,
  ): Promise<{ status: ExternalCampaignStatus }> {
    const assignments = COLUMNS.map((c) => sql`${raw(c)} = ${data[c]}`);
    const changed = sql`(${raw(COLUMNS.join(", "))}) IS DISTINCT FROM (${join(COLUMNS.map((c) => sql`${data[c]}`))})`;
    const touched = sql`(${changed} OR status = 'rejected')`;
    const resetsValidation = sql`(status = 'validated' AND ${changed})`;
    const { rows } = await this.unique(() =>
      this.pgConnection.getClient().query<{ status: ExternalCampaignStatus }>(sql`
        UPDATE ${this.table}
        SET ${join(assignments)},
          status = CASE
            WHEN status = 'rejected' THEN 'draft'
            WHEN status = 'published' THEN status
            WHEN ${changed} THEN 'draft'
            ELSE status
          END,
          rejection_reason = NULL,
          validated_at = CASE WHEN ${resetsValidation} THEN NULL ELSE validated_at END,
          validated_by = CASE WHEN ${resetsValidation} THEN NULL ELSE validated_by END,
          updated_at = CASE WHEN ${touched} THEN now() ELSE updated_at END,
          updated_by_user_id = CASE WHEN ${touched} THEN ${actor.user_id}::int ELSE updated_by_user_id END,
          updated_by_operator_id = CASE WHEN ${touched} THEN ${actor.operator_id}::int ELSE updated_by_operator_id END,
          updated_by_territory_id = CASE WHEN ${touched} THEN ${actor.territory_id}::int ELSE updated_by_territory_id END
        WHERE uuid = ${data.uuid} AND deleted_at IS NULL AND (status <> 'published' OR ${allowPublished}::boolean)
        RETURNING status
      `)
    );
    if (rows.length !== 1) throw await this.writeRefused(data.uuid);
    return rows[0];
  }

  // Suppression logique : la ligne reste, avec qui l'a supprimée.
  async delete(uuid: string, actor: ExternalCampaignActor, allowPublished: boolean): Promise<void> {
    const { rows } = await this.pgConnection.getClient().query(sql`
      UPDATE ${this.table}
      SET deleted_at = now(),
        deleted_by_user_id = ${actor.user_id}::int,
        deleted_by_operator_id = ${actor.operator_id}::int,
        deleted_by_territory_id = ${actor.territory_id}::int
      WHERE uuid = ${uuid} AND deleted_at IS NULL AND (status <> 'published' OR ${allowPublished}::boolean)
      RETURNING _id
    `);
    if (rows.length !== 1) throw await this.writeRefused(uuid);
  }

  async validate(uuid: string, updatedAt: string, userId: number | null): Promise<void> {
    await this.transition(
      "validate",
      uuid,
      updatedAt,
      "draft",
      sql`
      status = 'validated', validated_at = now(), validated_by = ${userId}::int
    `,
    );
  }

  async reject(uuid: string, updatedAt: string, reason: string, userId: number | null): Promise<void> {
    await this.transition(
      "reject",
      uuid,
      updatedAt,
      "draft",
      sql`
      status = 'rejected', rejection_reason = ${reason}, rejected_at = now(), rejected_by = ${userId}::int
    `,
    );
  }

  async publish(uuid: string, updatedAt: string, userId: number | null): Promise<void> {
    await this.transition(
      "publish",
      uuid,
      updatedAt,
      "validated",
      sql`
      status = 'published', published_at = now(), published_by = ${userId}::int
    `,
    );
  }

  // Verrou optimiste : updated_at est celui lu par l'admin (ms, Postgres garde les µs).
  private async transition(
    kind: keyof typeof TRANSITION_CONFLICT,
    uuid: string,
    updatedAt: string,
    from: ExternalCampaignStatus,
    assignments: Sql,
  ): Promise<void> {
    const { rows } = await this.unique(() =>
      this.pgConnection.getClient().query(sql`
        UPDATE ${this.table}
        SET ${assignments}, updated_at = now()
        WHERE uuid = ${uuid} AND deleted_at IS NULL AND status = ${from}
          AND date_trunc('milliseconds', updated_at) = ${updatedAt}::timestamptz
        RETURNING _id
      `)
    );
    if (rows.length === 1) return;
    const current = await this.find(uuid);
    if (!current) throw new NotFoundException(NOT_FOUND);
    throw new ConflictException(TRANSITION_CONFLICT[kind][current.status] ?? STALE_CAMPAIGN);
  }

  // Aucune ligne écrite : introuvable, ou publiée et réservée à l'équipe RPC.
  private async writeRefused(uuid: string): Promise<Error> {
    const current = await this.find(uuid);
    return current?.status === "published" ? new ConflictException(PUBLISHED) : new NotFoundException(NOT_FOUND);
  }

  async territoryLabel(type: ExternalCampaignInput["territory_type"], code: string): Promise<string | null> {
    if (type === "custom") {
      const { rows: [row] } = await this.pgConnection.getClient().query<{ label: string }>(sql`
        SELECT name AS label FROM territory.territory_group WHERE _id = ${Number(code)}::int AND deleted_at IS NULL
      `);
      return row?.label ?? null;
    }
    const column = raw(PERIMETER_COLUMN[type]);
    const label = raw(`l_${PERIMETER_COLUMN[type]}`);
    const { rows: [row] } = await this.pgConnection.getClient().query<{ label: string }>(sql`
      SELECT ${label} AS label FROM geo.perimeters
      WHERE year = (SELECT geo.get_latest_millesime()) AND ${column} = ${code} AND ${label} IS NOT NULL
      LIMIT 1
    `);
    return row?.label ?? null;
  }

  async searchTerritories(search: TerritorySearch): Promise<TerritorySearchResult[]> {
    try {
      const { rows } = await queryWithTimeout<TerritorySearchResult>(
        this.pgConnection.getClient(),
        territorySearchQuery(search),
        SEARCH_TIMEOUT_MS,
      );
      return rows;
    } catch (e) {
      throw isStatementTimeout(e) ? new ServiceUnavailableException() : e;
    }
  }

  async unknownOperatorIds(ids: number[]): Promise<number[]> {
    const { rows } = await this.pgConnection.getClient().query<{ id: number }>(sql`
      SELECT id FROM unnest(${ids}::int[]) AS id
      WHERE NOT EXISTS (SELECT 1 FROM operator.operators o WHERE o._id = id AND o.deleted_at IS NULL)
      ORDER BY id
    `);
    return rows.map((r) => r.id);
  }

  async resolveTerritory(territoryId: number): Promise<ResolvedTerritory | null> {
    const { rows: [row] } = await this.pgConnection.getClient().query<TerritoryGroupShape & { found: boolean }>(sql`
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
      if (e instanceof pg.DatabaseError && e.code === UNIQUE_VIOLATION) {
        throw new ConflictException(e.constraint === VALIDATED_KEY ? DUPLICATE_VALIDATED : DUPLICATE_AUTHOR);
      }
      throw e;
    }
  }
}
