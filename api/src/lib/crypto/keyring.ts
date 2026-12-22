import { createCipheriv, createDecipheriv, createHmac, hkdfSync, randomBytes } from "node:crypto";

export type PersonalField = "email" | "firstname" | "lastname";

// Les messages ne portent que version et champ : jamais de clé ni de valeur.
export class KeyringError extends Error {}

const MAX_VERSION = 32_767; // smallint
const KEY_BYTES = 32;
const IV_BYTES = 12;
const TAG_BYTES = 16;
const B64_KEY = /^[A-Za-z0-9+/]{43}=$/;

type Subkeys = { enc: Buffer; index: Buffer };

export const normalizeEmail = (email: string): string => email.trim().toLowerCase();

const subkey = (key: Buffer, info: string): Buffer =>
  Buffer.from(hkdfSync("sha256", key, Buffer.alloc(0), info, KEY_BYTES));

export class Keyring {
  readonly currentVersion: number;
  // Version 1 = clé vide : valeurs en clair.
  #keys: Map<number, Subkeys | null>;

  constructor(keys: Map<number, Subkeys | null>, currentVersion: number) {
    this.#keys = keys;
    this.currentVersion = currentVersion;
  }

  get versions(): number[] {
    return [...this.#keys.keys()].sort((a, b) => a - b);
  }

  encrypt(field: PersonalField, value: string | null): string | null {
    if (value === null) return null;
    const keys = this.#keysOf(this.currentVersion, field);
    if (!keys) return value;
    const iv = randomBytes(IV_BYTES);
    const cipher = createCipheriv("aes-256-gcm", keys.enc, iv, { authTagLength: TAG_BYTES });
    cipher.setAAD(this.#aad(this.currentVersion, field));
    const body = Buffer.concat([cipher.update(value, "utf8"), cipher.final()]);
    return Buffer.concat([iv, cipher.getAuthTag(), body]).toString("base64");
  }

  decrypt(version: number, field: PersonalField, value: string | null): string | null {
    if (value === null) return null;
    const keys = this.#keysOf(version, field);
    if (!keys) return value;
    const fail = () => new KeyringError(`déchiffrement impossible (version ${version}, champ ${field})`);
    const payload = Buffer.from(value, "base64");
    if (payload.length < IV_BYTES + TAG_BYTES || payload.toString("base64") !== value) throw fail();
    try {
      const decipher = createDecipheriv("aes-256-gcm", keys.enc, payload.subarray(0, IV_BYTES), {
        authTagLength: TAG_BYTES,
      });
      decipher.setAAD(this.#aad(version, field));
      decipher.setAuthTag(payload.subarray(IV_BYTES, IV_BYTES + TAG_BYTES));
      return Buffer.concat([decipher.update(payload.subarray(IV_BYTES + TAG_BYTES)), decipher.final()]).toString(
        "utf8",
      );
    } catch {
      throw fail();
    }
  }

  blindIndex(version: number, email: string): string {
    const keys = this.#keysOf(version, "email");
    const normalized = normalizeEmail(email);
    return keys ? createHmac("sha256", keys.index).update(normalized).digest("base64") : normalized;
  }

  blindIndexes(email: string): string[] {
    return this.versions.map((v) => this.blindIndex(v, email));
  }

  #keysOf(version: number, field: PersonalField): Subkeys | null {
    const keys = this.#keys.get(version);
    if (keys === undefined) throw new KeyringError(`clé de version ${version} absente (champ ${field})`);
    return keys;
  }

  #aad(version: number, field: PersonalField): Buffer {
    return Buffer.from(`${version}:${field}`);
  }
}

function parseVersion(raw: string): number {
  if (!/^[1-9][0-9]*$/.test(raw) || Number(raw) > MAX_VERSION) throw new KeyringError("version de clé invalide");
  return Number(raw);
}

// APP_ENCRYPTION_KEYS = « version:base64, ... » ; la version 1 (clé vide) est toujours implicite.
export function parseKeyring(keys: string | undefined, writeVersion: string | undefined): Keyring {
  const map = new Map<number, Subkeys | null>([[1, null]]);
  const seen = new Set<number>();
  const entries = (keys ?? "").trim() === "" ? [] : keys!.split(",");
  entries.forEach((entry, position) => {
    const sep = entry.indexOf(":");
    if (sep < 0) throw new KeyringError(`entrée ${position + 1} du trousseau invalide`);
    const version = parseVersion(entry.slice(0, sep).trim());
    const secret = entry.slice(sep + 1).trim();
    if (seen.has(version)) throw new KeyringError(`version ${version} en double`);
    seen.add(version);
    if (version === 1) {
      if (secret !== "") throw new KeyringError("la clé de version 1 doit rester vide");
      return;
    }
    const key = Buffer.from(secret, "base64");
    if (!B64_KEY.test(secret) || key.length !== KEY_BYTES || key.toString("base64") !== secret) {
      throw new KeyringError(`clé de version ${version} invalide (base64 de 32 octets attendu)`);
    }
    map.set(version, { enc: subkey(key, "rpc:personal-data:enc"), index: subkey(key, "rpc:personal-data:index") });
  });

  const unset = (writeVersion ?? "").trim() === "";
  if (unset && map.size > 1) {
    throw new KeyringError(
      "APP_ENCRYPTION_KEY_VERSION est obligatoire dès qu'une clé de version 2 ou plus est configurée",
    );
  }
  const wanted = unset ? 1 : parseVersion(writeVersion!.trim());
  if (!map.has(wanted)) throw new KeyringError(`version d'écriture ${wanted} absente du trousseau`);
  return new Keyring(map, wanted);
}
