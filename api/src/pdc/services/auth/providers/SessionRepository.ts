import { ConfigInterfaceResolver, provider } from "@/ilos/common/index.ts";
import { taggedLogger } from "@/lib/logger/tagged.ts";
import { SESSION_KEY_PREFIX } from "@/pdc/proxy/middlewares/sessionMiddleware.ts";
import { Redis } from "dep:redis";

const log = taggedLogger("[session]");

/**
 * Purge des sessions Redis d'un utilisateur.
 *
 * connect-redis n'indexe pas les sessions par user : elles sont stockées sous
 * `${SESSION_KEY_PREFIX}<sid>` avec une valeur JSON `{ cookie, user }`. Faute d'index,
 * on scanne le préfixe et on filtre sur `user._id` (approche pragmatique, cf. plan T4).
 * Volume attendu faible (sessions d'agents), SCAN non bloquant par lots.
 */
export class SessionRepository {
  static readonly ilos = provider();
  static readonly inject = [ConfigInterfaceResolver] as const;

  private config: ConfigInterfaceResolver;
  private client: Redis | null = null;

  constructor(config: ConfigInterfaceResolver) {
    this.config = config;
  }

  protected getClient(): Redis {
    if (!this.client) {
      this.client = new Redis(this.config.get("connections.redis"));
    }
    return this.client;
  }

  // Ferme la connexion Redis dédiée ; idempotent.
  async close(): Promise<void> {
    const client = this.client;
    this.client = null;
    await client?.quit();
  }

  // Hook de destruction ILOS (kernel.shutdown) : sans lui la socket garde le process CLI vivant.
  async destroy(): Promise<void> {
    await this.close();
  }

  async destroyByUser(userId: number): Promise<number> {
    return this.destroyByUsers([userId]);
  }

  // Détruit les sessions des utilisateurs donnés en un seul SCAN ; retourne le nombre supprimé.
  async destroyByUsers(userIds: number[]): Promise<number> {
    if (userIds.length === 0) return 0;

    const ids = new Set(userIds);
    const client = this.getClient();
    let cursor = 0;
    let destroyed = 0;

    do {
      const [cur, keys] = await client.scan(cursor, "MATCH", `${SESSION_KEY_PREFIX}*`, "COUNT", 100);
      cursor = parseInt(cur, 10);
      if (keys.length === 0) continue;

      const values = await client.mget(...keys);
      const toDelete = keys.filter((_key, i) => this.belongsTo(values[i], ids));
      if (toDelete.length > 0) destroyed += await client.del(...toDelete);
    } while (cursor > 0);

    return destroyed;
  }

  private belongsTo(raw: string | null, ids: Set<number>): boolean {
    if (!raw) return false;
    try {
      return ids.has(JSON.parse(raw)?.user?._id);
    } catch (_e) {
      // Session non-JSON ou corrompue : on l'ignore (ne bloque pas la purge).
      log.warn("unparsable key skipped");
      return false;
    }
  }
}
