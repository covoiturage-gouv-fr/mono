import pg from "pg";
import { ConflictException, NotFoundException, provider } from "#/ilos/common/index.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { join, raw, type Sql } from "#/lib/pg/sql.ts";
import { likeContains } from "#/lib/pg/likeContains.ts";
import {
  PERSONAL_DATA_TABLE,
  PersonalDataProvider,
  type PersonalDataRow,
} from "#/pdc/providers/personal-data/PersonalDataProvider.ts";
import { UserScopeRepository } from "#/pdc/services/auth/providers/UserScopeRepository.ts";
import type { UserResult } from "#/pdc/services/dashboard/actions/users/UsersAction.ts";
import {
  type CallerScope,
  type CreateUserDataInterface,
  type CreateUserResultInterface,
  type DeleteUserParamsInterface,
  type DeleteUserResultInterface,
  type InactiveUserToWarn,
  type UpdateUserDataInterface,
  type UpdateUserResultInterface,
  type UserAccess,
  type UsersParamsInterface,
  type UsersRepositoryInterface,
  UsersRepositoryInterfaceResolver,
  type UsersResultInterface,
} from "#/pdc/services/dashboard/interfaces/UsersRepositoryInterface.ts";

const UNIQUE_VIOLATION = "23505";
// Verrou consultatif des créations et modifications de comptes (faible volume).
const EMAIL_LOCK_KEY = 4_627_163_203;
const DUPLICATE_EMAIL = "Un compte existe déjà avec cet e-mail";

// Entrée de reconciliation des périmètres (formulaire, ou colonnes legacy d'un appel API direct).
type ScopeSeedData = {
  operator_id?: number | null;
  territory_id?: number | null;
  scopes?: Array<{ territory_id: number; is_default?: boolean }>;
};

export class UsersRepository implements UsersRepositoryInterface {
  static readonly ilos = provider({
    identifier: UsersRepositoryInterfaceResolver,
  });
  static readonly inject = [PostgresConnection, UserScopeRepository, PersonalDataProvider] as const;

  private pgConnection: PostgresConnection;
  private userScopeRepository: UserScopeRepository;
  private personalData: PersonalDataProvider;
  private readonly table = "auth.users";
  private readonly tablePersonalData = PERSONAL_DATA_TABLE;
  private readonly tableScopes = "auth.user_scopes";
  private readonly tableTerritory = "territory.territory_group";
  private readonly tableOperator = "operator.operators";
  private readonly tableCompany = "company.companies";

  constructor(
    pgConnection: PostgresConnection,
    userScopeRepository: UserScopeRepository,
    personalData: PersonalDataProvider,
  ) {
    this.pgConnection = pgConnection;
    this.userScopeRepository = userScopeRepository;
    this.personalData = personalData;
  }

  async getUsers(params: UsersParamsInterface): Promise<UsersResultInterface> {
    // Filtrage des périmètres via le pivot user_scopes ; LEFT JOIN pour ne pas perdre
    // les comptes sans scope (ex : registry.admin) lorsque le caller n'impose pas de filtre.
    const filters = [sql`TRUE`];
    if (params.id) {
      filters.push(sql`users._id = ${params.id}`);
    }
    if (params.operator_id) {
      filters.push(sql`us.operator_id = ${params.operator_id}`);
    }
    if (params.territory_id) {
      filters.push(sql`us.territory_id = ${params.territory_id}`);
    }
    const limit = params.limit || 25;
    const page = params.page || 1;
    const offset = (page - 1) * limit;

    // Recherche : e-mail et noms sont chiffrés, donc comparés en mémoire ; seuls les noms
    // d'opérateur et de territoire se filtrent en SQL. Le volume de comptes est faible.
    let total: number | undefined;
    let pageIds: number[] | undefined;
    if (params.search) {
      const ids = await this.searchIds(filters, params.search);
      total = ids.length;
      pageIds = ids.slice(offset, offset + limit);
      filters.push(sql`users._id = ANY(${pageIds}::int[])`);
    }

    // GROUP BY users._id (PK) : un user multi-territoires n'apparaît qu'une fois ;
    // le périmètre exposé est son scope par défaut dans le pivot.
    const query = sql`
      SELECT
        users._id as id,
        ${this.personalData.columns()},
        (ARRAY_AGG(us.operator_id ORDER BY us.is_default DESC, us._id ASC))[1] AS operator_id,
        (ARRAY_AGG(us.territory_id ORDER BY us.is_default DESC, us._id ASC))[1] AS territory_id,
        users.role,
        users.login_siret,
        -- Sous-requêtes : le WHERE dégrade le LEFT JOIN en jointure interne, il ne verrait
        -- que les scopes du caller.
        (SELECT COUNT(*) FROM ${raw(this.tableScopes)} s WHERE s.user_id = users._id)::int AS scopes_count,
        -- Périmètres complets : sans eux le formulaire d'édition réécrirait le compte avec le seul défaut.
        COALESCE((
          SELECT json_agg(json_build_object(
                            'territory_id', s.territory_id,
                            'is_default', s.is_default,
                            'territory_name', stg.name,
                            'siret', sc.siret
                          ) ORDER BY s.is_default DESC, s._id ASC)
          FROM ${raw(this.tableScopes)} s
          LEFT JOIN ${raw(this.tableTerritory)} stg ON stg._id = s.territory_id
          LEFT JOIN ${raw(this.tableCompany)} sc ON sc._id = stg.company_id
          WHERE s.user_id = users._id AND s.territory_id IS NOT NULL
        ), '[]'::json) AS scopes
      FROM ${raw(this.table)} AS users
      LEFT JOIN ${raw(this.tablePersonalData)} pd ON pd.user_id = users._id
      LEFT JOIN ${raw(this.tableScopes)} us ON us.user_id = users._id
      WHERE ${join(filters, " AND ")}
      GROUP BY users._id, pd.user_id
      ORDER BY users._id
      ${pageIds ? sql`` : sql`LIMIT ${limit} OFFSET ${offset}`}
    `;

    const { rows } = await this.pgConnection.getClient().query<
      Omit<UserResult, "email" | "firstname" | "lastname"> & PersonalDataRow
    >(query);
    if (total === undefined) {
      // Total = nombre de users distincts (le JOIN pivot démultiplie les lignes).
      const countResponse = await this.pgConnection.getClient().query<{ total: number }>(sql`
        SELECT COUNT(DISTINCT users._id) as total
        FROM ${raw(this.table)} AS users
        LEFT JOIN ${raw(this.tableScopes)} us ON us.user_id = users._id
        WHERE ${join(filters, " AND ")}
      `);
      total = countResponse.rows[0].total;
    }
    return {
      meta: {
        total,
        page: page,
        totalPages: Math.ceil(total / limit),
      },
      data: rows.map(({ pd_key_version, pd_email, pd_firstname, pd_lastname, ...row }) => {
        const { email, firstname, lastname } = this.personalData.openTolerant(row.id, {
          pd_key_version,
          pd_email,
          pd_firstname,
          pd_lastname,
        });
        return { ...row, firstname, lastname, email: email ?? "" };
      }),
    };
  }

  // Identifiants des comptes dont les noms, l'e-mail ou un rattachement contient la recherche (sous-chaîne littérale).
  private async searchIds(filters: Sql[], search: string): Promise<number[]> {
    const pattern = likeContains(search);
    const { rows } = await this.pgConnection.getClient().query<{ id: number; name_match: boolean } & PersonalDataRow>(
      sql`
      SELECT
        users._id AS id,
        COALESCE(bool_or(o.name ILIKE ${pattern} ESCAPE '\\' OR tg.name ILIKE ${pattern} ESCAPE '\\'), false) AS name_match,
        ${this.personalData.columns()}
      FROM ${raw(this.table)} AS users
      LEFT JOIN ${raw(this.tablePersonalData)} pd ON pd.user_id = users._id
      LEFT JOIN ${raw(this.tableScopes)} us ON us.user_id = users._id
      LEFT JOIN ${raw(this.tableTerritory)} tg ON tg._id = us.territory_id
      LEFT JOIN ${raw(this.tableOperator)} o ON o._id = us.operator_id
      WHERE ${join(filters, " AND ")}
      GROUP BY users._id, pd.user_id
      ORDER BY users._id
    `,
    );
    const needle = search.toLowerCase();
    return rows.filter((row) => {
      if (row.name_match) return true;
      const { email, firstname, lastname } = this.personalData.openTolerant(row.id, row);
      return [firstname, lastname, email].some((v) => v?.toLowerCase().includes(needle));
    }).map((row) => row.id);
  }

  async createUser(data: CreateUserDataInterface): Promise<CreateUserResultInterface> {
    const email = data.email.trim().toLowerCase();
    // Un seul ordre : compte et données personnelles s'écrivent ensemble ou pas du tout.
    const query = sql`
      WITH u AS (
        INSERT INTO ${raw(this.table)} (role, login_siret)
        VALUES (${data.role}, ${data.login_siret ?? null})
        RETURNING _id
      ), p AS (
        ${this.personalData.upsertFromU({ email, firstname: data.firstname, lastname: data.lastname })}
      )
      SELECT _id FROM u
    `;
    const { rows } = await this.writeUnique(email, undefined, (db) => db.query<{ _id: number }>(query));
    if (rows.length !== 1) {
      throw new Error("Unable to create user");
    }
    // Source de vérité : le pivot user_scopes (défaut = scope initial).
    await this.seedScopes(rows[0]._id, data);
    return {
      success: true,
      message: `user ${rows[0]._id} created`,
      id: rows[0]._id,
    };
  }

  // Périmètres demandés, défaut en tête (drapeau is_default, à défaut le premier de la liste).
  private requestedTerritories(data: ScopeSeedData): number[] {
    const scopes = data.scopes?.length ? data.scopes : data.territory_id ? [{ territory_id: data.territory_id }] : [];
    const ordered = [...scopes].sort((a, b) => Number(b.is_default ?? false) - Number(a.is_default ?? false));
    return [...new Set(ordered.map((s) => s.territory_id))];
  }

  // Reconcilie user_scopes avec le formulaire, via UserScopeRepository.
  private async seedScopes(userId: number, data: ScopeSeedData): Promise<void> {
    // Reset idempotent (no-op à la création, resynchronise à l'update).
    await this.pgConnection.getClient().query(sql`
      DELETE FROM ${raw(this.tableScopes)} WHERE user_id = ${userId}
    `);

    if (data.operator_id) {
      await this.userScopeRepository.setOperator(userId, data.operator_id);
      return;
    }

    const territories = this.requestedTerritories(data);
    for (let i = 0; i < territories.length; i++) {
      await this.userScopeRepository.addTerritory(userId, territories[i], i === 0);
    }
  }

  async deleteUser(
    params: DeleteUserParamsInterface & { operator_id?: number; territory_id?: number },
  ): Promise<DeleteUserResultInterface> {
    const checks = [];
    if (params.operator_id) {
      checks.push(sql`us.operator_id = ${params.operator_id}`);
    }
    if (params.territory_id) {
      checks.push(sql`us.territory_id = ${params.territory_id}`);
    }

    if (checks.length) {
      const { rows: counts } = await this.pgConnection.getClient().query<{ total: number; granted: number }>(sql`
        SELECT
          count(*)::int AS total,
          count(*) FILTER (WHERE ${join(checks, " OR ")})::int AS granted
        FROM ${raw(this.tableScopes)} us
        WHERE us.user_id = ${params.id}
      `);
      // Périmètre non accordé (ou compte inconnu) : on refuse.
      if (!counts.length || counts[0].granted < checks.length) {
        throw new NotFoundException();
      }
      if (counts[0].total > 1) {
        // Un scope opérateur est 1:1 : multi-périmètres ici = incohérent, on refuse.
        if (!params.territory_id) {
          throw new ConflictException(`user ${params.id} has multiple scopes`);
        }
        await this.userScopeRepository.removeTerritory(params.id, params.territory_id);
        return {
          success: true,
          message: `territory ${params.territory_id} released for user ${params.id}`,
          outcome: "scope_released",
        };
      }
    }

    const query = sql`
      DELETE FROM ${raw(this.table)} AS users
      WHERE users._id = ${params.id}
      RETURNING users._id
    `;
    const { rows } = await this.pgConnection.getClient().query(query);
    if (rows.length !== 1) {
      throw new NotFoundException();
    }
    return { success: true, message: `user ${params.id} deleted`, outcome: "user_deleted" };
  }

  async updateUser(data: UpdateUserDataInterface): Promise<UpdateUserResultInterface> {
    // Champ privilégié : on ne l'écrit que si l'appelant l'a fourni. L'écrire inconditionnellement
    // viderait le SIREN à chaque modification par un admin de territoire, et le contrôle ProConnect
    // étant fail-closed, le compte ne pourrait plus se connecter.
    const email = data.email.trim().toLowerCase();
    const loginSiret = data.login_siret !== undefined ? sql`login_siret = ${data.login_siret},` : sql``;

    const query = sql`
      WITH u AS (
        UPDATE ${raw(this.table)}
        SET
          role = ${data.role},
          ${loginSiret}
          updated_at = now()
        WHERE _id = ${data.id}
        RETURNING _id
      ), p AS (
        ${this.personalData.upsertFromU({ email, firstname: data.firstname, lastname: data.lastname })}
      )
      SELECT _id FROM u
    `;
    const { rows } = await this.writeUnique(email, data.id, (db) => db.query<{ _id: number }>(query));
    if (rows.length !== 1) {
      throw new NotFoundException(`User ${data.id} not found`);
    }
    // Pivot touché seulement si le formulaire porte des périmètres (ou bascule vers un opérateur) :
    // un admin de territoire n'en envoie pas, et ne doit pas amputer un compte multi-territoires.
    if (data.scopes?.length || data.operator_id) {
      await this.seedScopes(data.id, data);
    }
    return {
      success: true,
      message: `user ${data.id} updated`,
      id: data.id,
    };
  }

  async findUserAccess(id: number, caller: CallerScope): Promise<UserAccess | null> {
    // Étranger = absent des rattachements de l'appelant (lignes brutes) ; sans appelant, tout l'est (fail-closed).
    const { rows } = await this.pgConnection.getClient().query<UserAccess>(sql`
      SELECT
        u.role,
        (
          SELECT count(*) FROM ${raw(this.tableScopes)} s
          WHERE s.user_id = u._id
            AND NOT EXISTS (
              SELECT 1 FROM ${raw(this.tableScopes)} c
              WHERE c.user_id = ${caller._id ?? null}
                AND c.territory_id IS NOT DISTINCT FROM s.territory_id
                AND c.operator_id IS NOT DISTINCT FROM s.operator_id
            )
        )::int AS foreign_scopes
      FROM ${raw(this.table)} u
      WHERE u._id = ${id}
    `);
    return rows[0] ?? null;
  }

  // Vérification et écriture sous un verrou global : l'index unique ne couvre pas deux versions de clé différentes.
  private async writeUnique<T>(
    email: string,
    exceptId: number | undefined,
    write: (db: pg.PoolClient) => Promise<T>,
  ): Promise<T> {
    const client = await this.pgConnection.getClient().connect();
    let failure: Error | undefined;
    try {
      await client.query("BEGIN");
      await client.query(sql`SELECT pg_advisory_xact_lock(${EMAIL_LOCK_KEY}::bigint)`);
      if (await this.personalData.findUserId(client, email, exceptId) !== null) {
        throw new ConflictException(DUPLICATE_EMAIL);
      }
      const result = await write(client);
      await client.query("COMMIT");
      return result;
    } catch (e) {
      await client.query("ROLLBACK").catch((r) => failure = r);
      if (e instanceof pg.DatabaseError && e.code === UNIQUE_VIOLATION) throw new ConflictException(DUPLICATE_EMAIL);
      throw e;
    } finally {
      client.release(failure);
    }
  }

  async findUsersToWarn(inactivity: string): Promise<InactiveUserToWarn[]> {
    // JOIN : un compte sans données personnelles (effacé) n'a aucune adresse à avertir.
    const { rows } = await this.pgConnection.getClient().query<{ _id: number } & PersonalDataRow>(sql`
      SELECT u._id, ${this.personalData.columns()}
      FROM ${raw(this.table)} u
      JOIN ${raw(this.tablePersonalData)} pd ON pd.user_id = u._id
      WHERE u.last_login_at < now() - ${inactivity}::interval
        AND u.deletion_warned_at IS NULL
        AND u.role NOT LIKE 'registry.%'
      ORDER BY u._id
    `);
    const users: InactiveUserToWarn[] = [];
    for (const row of rows) {
      const { email, firstname, lastname } = this.personalData.openTolerant(row._id, row);
      if (email) users.push({ _id: row._id, email, firstname, lastname });
    }
    return users;
  }

  async markUserWarned(id: number): Promise<void> {
    await this.pgConnection.getClient().query(sql`
      UPDATE ${raw(this.table)} SET deletion_warned_at = now() WHERE _id = ${id}
    `);
  }

  async findUsersToDelete(grace: string): Promise<Array<{ _id: number }>> {
    const { rows } = await this.pgConnection.getClient().query<{ _id: number }>(sql`
      SELECT _id
      FROM ${raw(this.table)}
      WHERE deletion_warned_at < now() - ${grace}::interval
        AND last_login_at < deletion_warned_at
        AND role NOT LIKE 'registry.%'
    `);
    return rows;
  }

  // Suppression atomique : le DELETE ré-applique les mêmes filtres que la sélection,
  // pour ne pas supprimer un compte reconnecté (deletion_warned_at remis à NULL) entre
  // un SELECT et un DELETE séparés.
  async deleteInactiveUsers(grace: string): Promise<Array<{ _id: number }>> {
    const { rows } = await this.pgConnection.getClient().query<{ _id: number }>(sql`
      DELETE FROM ${raw(this.table)}
      WHERE deletion_warned_at < now() - ${grace}::interval
        AND last_login_at < deletion_warned_at
        AND role NOT LIKE 'registry.%'
      RETURNING _id
    `);
    return rows;
  }
}
