import { provider } from "#/ilos/common/index.ts";
import { type Keyring, KeyringError, parseKeyring } from "#/lib/crypto/keyring.ts";
import { isHardenedEnv } from "#/lib/env/hardened.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import sql, { raw, type Sql } from "#/lib/pg/sql.ts";
import process from "node:process";

const log = taggedLogger("[personal-data]");

export type PersonalData = { email: string; firstname: string | null; lastname: string | null };
export type SealedPersonalData = {
  key_version: number;
  email: string;
  email_index: string;
  firstname: string | null;
  lastname: string | null;
};
// Colonnes lues via LEFT JOIN (voir `columns`) : toutes null quand le compte n'a plus de données.
export type PersonalDataRow = {
  pd_key_version: number | null;
  pd_email: string | null;
  pd_firstname: string | null;
  pd_lastname: string | null;
};
export type OpenedPersonalData = { email: string | null; firstname: string | null; lastname: string | null };
type Db = { query: (q: Sql) => Promise<{ rows: Record<string, unknown>[] }> };

export const PERSONAL_DATA_TABLE = "auth.user_personal_data";

export function assessStoredVersions(stored: number[], keyring: Keyring): { missing: number[]; newer: number[] } {
  const known = new Set(keyring.versions);
  const sorted = [...stored].sort((a, b) => a - b);
  return {
    missing: sorted.filter((v) => !known.has(v)),
    newer: sorted.filter((v) => known.has(v) && v > keyring.currentVersion),
  };
}

export class PersonalDataProvider {
  static readonly ilos = provider();

  readonly keyring: Keyring;
  #env: Record<string, string | undefined>;

  // Sans trousseau injecté : lu dans APP_ENCRYPTION_KEYS / APP_ENCRYPTION_KEY_VERSION (échec au démarrage si invalide).
  constructor(keyring: Keyring | undefined = undefined, env: Record<string, string | undefined> = process.env) {
    this.#env = env;
    this.keyring = keyring ?? parseKeyring(env.APP_ENCRYPTION_KEYS, env.APP_ENCRYPTION_KEY_VERSION);
  }

  get currentVersion(): number {
    return this.keyring.currentVersion;
  }

  init(): void {
    if (this.currentVersion !== 1 || !isHardenedEnv(this.#env)) return;
    log.warn(
      this.keyring.versions.length === 1
        ? "données des comptes stockées en clair : aucune clé de chiffrement configurée"
        : "données des comptes écrites en clair : clés présentes mais version d'écriture 1",
    );
  }

  // Au démarrage de l'API : une version stockée sans clé rend des comptes illisibles ; une version plus haute que l'écriture est un retour arrière.
  async assertStoredVersions(db: Db): Promise<void> {
    const { rows } = await db.query(sql`SELECT DISTINCT key_version FROM ${raw(PERSONAL_DATA_TABLE)}`);
    const { missing, newer } = assessStoredVersions(rows.map((r) => Number(r.key_version)), this.keyring);
    if (missing.length) {
      throw new KeyringError(
        `des comptes sont chiffrés avec des versions de clé absentes du trousseau : ${missing.join(", ")}`,
      );
    }
    if (newer.length) {
      log.error("version d'écriture inférieure à des versions stockées (retour arrière)", {
        write: this.currentVersion,
        stored: newer.join("."),
      });
    }
  }

  // Lecture tolérante : une ligne illisible est journalisée par identifiant seul et rendue vide.
  openTolerant(userId: number | null, row: PersonalDataRow): OpenedPersonalData {
    try {
      return this.open(row);
    } catch (e) {
      if (!(e instanceof KeyringError)) throw e;
      log.error("decrypt failed", { id: userId ?? undefined, error: errorCode(e) });
      return { email: null, firstname: null, lastname: null };
    }
  }

  seal(data: PersonalData): SealedPersonalData {
    const { keyring } = this;
    return {
      key_version: keyring.currentVersion,
      email: keyring.encrypt("email", data.email)!,
      email_index: keyring.blindIndex(keyring.currentVersion, data.email),
      firstname: keyring.encrypt("firstname", data.firstname),
      lastname: keyring.encrypt("lastname", data.lastname),
    };
  }

  open(row: PersonalDataRow): OpenedPersonalData {
    const version = row.pd_key_version;
    if (version === null) return { email: null, firstname: null, lastname: null };
    return {
      email: this.keyring.decrypt(version, "email", row.pd_email),
      firstname: this.keyring.decrypt(version, "firstname", row.pd_firstname),
      lastname: this.keyring.decrypt(version, "lastname", row.pd_lastname),
    };
  }

  emailIndexes(email: string): string[] {
    return this.keyring.blindIndexes(email);
  }

  // Colonnes à sélectionner avec `LEFT JOIN auth.user_personal_data <alias> ON <alias>.user_id = ...`.
  columns(alias = "pd"): Sql {
    return raw(
      `${alias}.key_version AS pd_key_version, ${alias}.email AS pd_email, ` +
        `${alias}.firstname AS pd_firstname, ${alias}.lastname AS pd_lastname`,
    );
  }

  // Fragment d'un CTE : écrit les données du compte `u._id` (CTE `u` du même WITH), toujours à la version courante.
  upsertFromU(data: PersonalData): Sql {
    const s = this.seal(data);
    return sql`
      INSERT INTO ${raw(PERSONAL_DATA_TABLE)} (user_id, key_version, email, email_index, firstname, lastname)
      SELECT u._id, ${s.key_version}::smallint, ${s.email}, ${s.email_index}, ${s.firstname}, ${s.lastname} FROM u
      ON CONFLICT (user_id) DO UPDATE SET
        key_version = excluded.key_version, email = excluded.email, email_index = excluded.email_index,
        firstname = excluded.firstname, lastname = excluded.lastname, updated_at = now()
    `;
  }

  async save(db: Db, userId: number, data: PersonalData): Promise<void> {
    await db.query(sql`WITH u AS (SELECT ${userId}::int AS _id) ${this.upsertFromU(data)}`);
  }

  async findUserId(db: Db, email: string, exceptId?: number): Promise<number | null> {
    const { rows } = await db.query(sql`
      SELECT user_id FROM ${raw(PERSONAL_DATA_TABLE)}
      WHERE email_index = ANY(${this.emailIndexes(email)}::text[]) AND user_id IS DISTINCT FROM ${exceptId ?? null}::int
      ORDER BY user_id LIMIT 1
    `);
    return rows.length ? Number(rows[0].user_id) : null;
  }
}
