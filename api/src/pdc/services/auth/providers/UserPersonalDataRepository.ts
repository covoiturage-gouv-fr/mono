import type pg from "pg";
import { provider } from "#/ilos/common/index.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import { KeyringError } from "#/lib/crypto/keyring.ts";
import sql, { raw } from "#/lib/pg/sql.ts";
import { PERSONAL_DATA_TABLE, PersonalDataProvider } from "#/pdc/providers/personal-data/PersonalDataProvider.ts";

export type BatchResult = { scanned: number; done: number; failed: number[]; last: number | null };
export type VersionCounts = Record<number, number>;

type LegacyRow = { _id: number; email: string; firstname: string | null; lastname: string | null };
type StoredRow = {
  user_id: number;
  key_version: number;
  email: string;
  firstname: string | null;
  lastname: string | null;
};

const UNIQUE_VIOLATION = "23505";

// Opérations de `user:reencrypt` sur auth.user_personal_data.
export class UserPersonalDataRepository {
  static readonly ilos = provider();
  static readonly inject = [PostgresConnection, PersonalDataProvider] as const;

  protected connection: PostgresConnection;
  protected personalData: PersonalDataProvider;
  constructor(connection: PostgresConnection, personalData: PersonalDataProvider) {
    this.connection = connection;
    this.personalData = personalData;
  }

  get currentVersion(): number {
    return this.personalData.currentVersion;
  }

  async countByVersion(): Promise<VersionCounts> {
    const { rows } = await this.connection.getClient().query<{ key_version: number; n: number }>(sql`
      SELECT key_version, count(*)::int AS n FROM ${raw(PERSONAL_DATA_TABLE)} GROUP BY key_version ORDER BY key_version
    `);
    return Object.fromEntries(rows.map((r) => [r.key_version, r.n]));
  }

  async countLegacyToCopy(): Promise<number> {
    const { rows } = await this.connection.getClient().query<{ n: number }>(sql`
      SELECT count(*)::int AS n FROM auth.users u
      WHERE u.email IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM ${raw(PERSONAL_DATA_TABLE)} pd WHERE pd.user_id = u._id)
    `);
    return rows[0].n;
  }

  async countOutdated(): Promise<number> {
    const { rows } = await this.connection.getClient().query<{ n: number }>(sql`
      SELECT count(*)::int AS n FROM ${raw(PERSONAL_DATA_TABLE)} WHERE key_version <> ${this.currentVersion}
    `);
    return rows[0].n;
  }

  // (a) Comptes créés par un ancien pod pendant le déploiement : seulement les colonnes d'origine.
  async copyLegacyBatch(after: number, batch: number): Promise<BatchResult> {
    const pool = this.connection.getClient();
    const { rows } = await pool.query<LegacyRow>(sql`
      SELECT u._id, u.email, u.firstname, u.lastname FROM auth.users u
      WHERE u.email IS NOT NULL AND u._id > ${after}
        AND NOT EXISTS (SELECT 1 FROM ${raw(PERSONAL_DATA_TABLE)} pd WHERE pd.user_id = u._id)
      ORDER BY u._id LIMIT ${batch}
    `);
    const failed: number[] = [];
    let done = 0;
    for (const row of rows) {
      try {
        const s = this.personalData.seal({ email: row.email, firstname: row.firstname, lastname: row.lastname });
        const { rowCount } = await pool.query(sql`
          INSERT INTO ${raw(PERSONAL_DATA_TABLE)} (user_id, key_version, email, email_index, firstname, lastname)
          VALUES (${row._id}, ${s.key_version}::smallint, ${s.email}, ${s.email_index}, ${s.firstname}, ${s.lastname})
          ON CONFLICT (user_id) DO NOTHING
        `);
        done += rowCount ?? 0;
      } catch (e) {
        if (!isUnique(e) && !(e instanceof KeyringError)) throw e;
        failed.push(row._id);
      }
    }
    return { scanned: rows.length, done, failed, last: rows.at(-1)?._id ?? null };
  }

  // (b) Une transaction par lot ; les lignes verrouillées par un autre processus sont laissées au passage suivant.
  async reencryptBatch(after: number, batch: number): Promise<BatchResult> {
    const client = await this.connection.getClient().connect();
    let failure: Error | undefined;
    try {
      await client.query("BEGIN");
      const { rows } = await client.query<StoredRow>(sql`
        SELECT user_id, key_version, email, firstname, lastname FROM ${raw(PERSONAL_DATA_TABLE)}
        WHERE key_version <> ${this.currentVersion} AND user_id > ${after}
        ORDER BY user_id LIMIT ${batch}
        FOR UPDATE SKIP LOCKED
      `);
      const failed: number[] = [];
      let done = 0;
      for (const row of rows) {
        await client.query("SAVEPOINT row");
        try {
          const keyring = this.personalData.keyring;
          const s = this.personalData.seal({
            email: keyring.decrypt(row.key_version, "email", row.email)!,
            firstname: keyring.decrypt(row.key_version, "firstname", row.firstname),
            lastname: keyring.decrypt(row.key_version, "lastname", row.lastname),
          });
          await client.query(sql`
            UPDATE ${raw(PERSONAL_DATA_TABLE)}
            SET key_version = ${s.key_version}::smallint, email = ${s.email}, email_index = ${s.email_index},
                firstname = ${s.firstname}, lastname = ${s.lastname}, updated_at = now()
            WHERE user_id = ${row.user_id}
          `);
          await client.query("RELEASE SAVEPOINT row");
          done++;
        } catch (e) {
          if (!isUnique(e) && !(e instanceof KeyringError)) throw e;
          await client.query("ROLLBACK TO SAVEPOINT row");
          failed.push(row.user_id);
        }
      }
      await client.query("COMMIT");
      return { scanned: rows.length, done, failed, last: rows.at(-1)?.user_id ?? null };
    } catch (e) {
      failure = e as Error;
      await client.query("ROLLBACK").catch(() => {});
      throw e;
    } finally {
      client.release(failure);
    }
  }

  // (c) Vide les colonnes d'origine des comptes déjà écrits à la version courante.
  // Les lignes auth.users sont verrouillées d'abord : une édition d'un ancien pod (le déclencheur repasse la ligne en
  // version 1) est soit terminée avant le verrou, et relue par l'UPDATE, soit attend la fin du vidage.
  async clearLegacyBatch(after: number, batch: number): Promise<BatchResult> {
    const client = await this.connection.getClient().connect();
    let failure: Error | undefined;
    try {
      await client.query("BEGIN");
      const { rows } = await client.query<{ _id: number }>(sql`
        SELECT u._id FROM auth.users u
        WHERE u._id > ${after} AND (u.email IS NOT NULL OR u.firstname IS NOT NULL OR u.lastname IS NOT NULL)
          AND EXISTS (SELECT 1 FROM ${
        raw(PERSONAL_DATA_TABLE)
      } pd WHERE pd.user_id = u._id AND pd.key_version = ${this.currentVersion})
        ORDER BY u._id LIMIT ${batch}
        FOR UPDATE OF u SKIP LOCKED
      `);
      const ids = rows.map((r) => r._id);
      const { rowCount } = await client.query(sql`
        UPDATE auth.users u SET email = NULL, firstname = NULL, lastname = NULL
        FROM ${raw(PERSONAL_DATA_TABLE)} pd
        WHERE u._id = ANY(${ids}::int[]) AND pd.user_id = u._id AND pd.key_version = ${this.currentVersion}
      `);
      await client.query("COMMIT");
      return { scanned: ids.length, done: rowCount ?? 0, failed: [], last: ids.at(-1) ?? null };
    } catch (e) {
      failure = e as Error;
      await client.query("ROLLBACK").catch(() => {});
      throw e;
    } finally {
      client.release(failure);
    }
  }

  // Comptes dont les colonnes d'origine restent remplies alors qu'une clé est active.
  async countLegacyLeft(): Promise<number> {
    const { rows } = await this.connection.getClient().query<{ n: number }>(sql`
      SELECT count(*)::int AS n FROM auth.users WHERE email IS NOT NULL OR firstname IS NOT NULL OR lastname IS NOT NULL
    `);
    return rows[0].n;
  }
}

const isUnique = (e: unknown): boolean => (e as pg.DatabaseError | undefined)?.code === UNIQUE_VIOLATION;
