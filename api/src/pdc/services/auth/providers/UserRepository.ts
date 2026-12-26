import { provider } from "#/ilos/common/index.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { fromObject, raw, type RawValue } from "#/lib/pg/sql.ts";
import {
  PERSONAL_DATA_TABLE,
  PersonalDataProvider,
  type PersonalDataRow,
} from "#/pdc/providers/personal-data/PersonalDataProvider.ts";
import { type UserScope, UserScopeRepository } from "#/pdc/services/auth/providers/UserScopeRepository.ts";

export type LocalSiretUser = {
  email: string;
  role: string;
  login_siren: string | null;
  login_siret: string | null;
  operator_id: number | null;
  territory_id: number | null;
  siret: string | null;
  _id: number;
  analytics_id: string;
  organisation: string | null;
  scopes: UserScope[];
};

export type ProConnectLink = "linked" | "match" | "mismatch" | "taken";
type ProConnectLinkRow = { _id: number; proconnect_sub: string | null };

// État du lien compte ↔ sub ProConnect avant écriture ; « unlinked » = premier login, à enregistrer.
export function proconnectLinkState(
  userId: number,
  sub: string,
  rows: ProConnectLinkRow[],
): Exclude<ProConnectLink, "linked"> | "unlinked" {
  if (!sub) return "mismatch";
  if (rows.some((r) => r._id !== userId && r.proconnect_sub === sub)) return "taken";
  const own = rows.find((r) => r._id === userId);
  if (!own) return "mismatch";
  if (own.proconnect_sub === null) return "unlinked";
  return own.proconnect_sub === sub ? "match" : "mismatch";
}

// Identité de base lue sur auth.users ; e-mail et noms viennent de user_personal_data, les périmètres de user_scopes.
type UserIdentity = {
  email: string | null;
  role: string;
  login_siren: string | null;
  login_siret: string | null;
  _id: number;
  analytics_id: string;
};
type UserIdentityRow = Omit<UserIdentity, "email"> & PersonalDataRow;

export class UserRepository {
  static readonly ilos = provider();
  static readonly inject = [PostgresConnection, UserScopeRepository, PersonalDataProvider] as const;

  protected denoConnection: PostgresConnection;
  protected userScopeRepository: UserScopeRepository;
  protected personalData: PersonalDataProvider;
  public readonly table = "auth.users";

  constructor(
    denoConnection: PostgresConnection,
    userScopeRepository: UserScopeRepository,
    personalData: PersonalDataProvider,
  ) {
    this.denoConnection = denoConnection;
    this.userScopeRepository = userScopeRepository;
    this.personalData = personalData;
  }

  // Existence du compte : sert à invalider une session dont l'utilisateur a été supprimé.
  async findById(id: number): Promise<Omit<UserIdentity, "email"> | null> {
    const { rows } = await this.denoConnection.getClient().query<Omit<UserIdentity, "email">>(sql`
      SELECT u.role, u.login_siren, u.login_siret, u._id, u.analytics_id
      FROM ${raw(this.table)} u
      WHERE u._id = ${id}
      LIMIT 1
    `);
    return rows[0] ?? null;
  }

  private identity(row: UserIdentityRow): UserIdentity {
    const { pd_key_version: _v, pd_email: _e, pd_firstname: _f, pd_lastname: _l, ...rest } = row;
    return { ...rest, email: this.personalData.open(row).email };
  }

  async authenticateByEmail(email: string, data: Record<string, RawValue> = {}): Promise<LocalSiretUser | null> {
    if (!email) return null;
    const { rows } = await this.denoConnection.getClient().query<UserIdentityRow>(sql`
      SELECT
        u.role,
        u.login_siren,
        u.login_siret,
        u._id,
        u.analytics_id,
        ${this.personalData.columns()}
      FROM ${raw(this.table)} u
      JOIN ${raw(PERSONAL_DATA_TABLE)} pd ON pd.user_id = u._id
      WHERE pd.email_index = ANY(${this.personalData.emailIndexes(email)}::text[])
      ORDER BY u._id
      LIMIT 1
    `);

    if (!rows.length) return null;
    const identity = this.identity(rows[0]);

    // Update last_login_at and other data if provided
    const fields = fromObject({ ...data, last_login_at: "NOW()", deletion_warned_at: raw("NULL") });
    await this.denoConnection.getClient().query<{ role: string }>(sql`
      UPDATE ${raw(this.table)}
      SET ${fields}
      WHERE _id = ${identity._id}
    `);

    // Périmètres : liste complète (dropdown) + défaut (contexte actif), fallback MIN(_id) porté par le repo.
    const scopes = await this.userScopeRepository.findByUser(identity._id);
    const def = await this.userScopeRepository.findDefault(identity._id);
    const active =
      scopes.find((s) =>
        def?.operator_id != null
          ? s.operator_id === def.operator_id
          : def?.territory_id != null && s.territory_id === def.territory_id
      ) ?? scopes[0];

    return {
      email: identity.email ?? email.trim().toLowerCase(),
      role: identity.role,
      login_siren: identity.login_siren,
      login_siret: identity.login_siret,
      _id: identity._id,
      analytics_id: identity.analytics_id,
      operator_id: def?.operator_id ?? null,
      territory_id: def?.territory_id ?? null,
      siret: active?.siret ?? null,
      organisation: active?.label ?? null,
      scopes,
    };
  }

  // Lie le compte au sub ProConnect au premier login ; fail-closed sur toute course ou conflit.
  async linkProConnect(userId: number, sub: string, issuer?: string): Promise<ProConnectLink> {
    const client = this.denoConnection.getClient();
    const { rows } = await client.query<ProConnectLinkRow>(sql`
      SELECT _id, proconnect_sub FROM ${raw(this.table)}
      WHERE _id = ${userId} OR proconnect_sub = ${sub}
    `);
    const state = proconnectLinkState(userId, sub, rows);
    if (state !== "unlinked") return state;
    try {
      const { rowCount } = await client.query(sql`
        UPDATE ${raw(this.table)}
        SET proconnect_sub = ${sub}, proconnect_issuer = ${issuer ?? null}
        WHERE _id = ${userId} AND proconnect_sub IS NULL
      `);
      return rowCount === 1 ? "linked" : "mismatch";
    } catch (e) {
      if ((e as { code?: string }).code === "23505") return "taken";
      throw e;
    }
  }

  // Réinitialisation par l'équipe : le prochain login ProConnect relie à nouveau le compte.
  async unlinkProConnect(email: string): Promise<number[]> {
    if (!email.trim()) return [];
    const { rows } = await this.denoConnection.getClient().query<{ _id: number }>(sql`
      UPDATE ${raw(this.table)} u
      SET proconnect_sub = NULL, proconnect_issuer = NULL
      FROM ${raw(PERSONAL_DATA_TABLE)} pd
      WHERE pd.user_id = u._id AND pd.email_index = ANY(${this.personalData.emailIndexes(email)}::text[])
      RETURNING u._id
    `);
    return rows.map((r) => r._id);
  }
}
