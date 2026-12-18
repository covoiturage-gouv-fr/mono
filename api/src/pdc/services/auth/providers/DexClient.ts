import {
  ConfigInterfaceResolver,
  ConflictException,
  type InitHookInterface,
  NotFoundException,
  provider,
  ServiceUnavailableException,
} from "#/ilos/common/index.ts";
import { isShadowEnv } from "#/lib/env/hardened.ts";
import { bcrypt_hash } from "#/lib/crypto/index.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import { randomString, v4 } from "#/lib/uuid/index.ts";
import { dexCredentials, dexCredentialsSpec } from "#/pdc/services/auth/dex/credentials.ts";
import { type DexGrpcClient, getDexClient } from "#/pdc/services/auth/dex/getDexClient.ts";
import {
  CredentialsRole,
  CredentialsWithMeta,
  type DexClientCreateResult,
  type DexClientDeleteResult,
  type DexClientReadResult,
} from "../dto/Credentials.ts";
import { type CredentialsMeta, CredentialsRepository } from "./CredentialsRepository.ts";
import { type CredentialsActor, type DeleteAudit, logCredentialsEvent } from "../helpers/credentialsAudit.ts";
import { keyRef, RevokedCredentialsRepository } from "./RevokedCredentialsRepository.ts";

const log = taggedLogger("[credentials]");

export const MAX_KEYS_PER_OPERATOR = 20;

const creatorOf = (m?: CredentialsMeta): CredentialsWithMeta["created_by"] => {
  if (m?.created_by_role?.startsWith("registry.")) return { firstname: null, lastname: null, rpc_team: true };
  return m && (m.created_by_firstname || m.created_by_lastname)
    ? { firstname: m.created_by_firstname, lastname: m.created_by_lastname, rpc_team: false }
    : null;
};

export class DexClient implements InitHookInterface {
  static readonly ilos = provider();
  static readonly inject = [ConfigInterfaceResolver, RevokedCredentialsRepository, CredentialsRepository] as const;

  protected config: ConfigInterfaceResolver;
  protected revoked: RevokedCredentialsRepository;
  protected credentials: CredentialsRepository;
  #client: Promise<DexGrpcClient> | undefined;

  constructor(
    config: ConfigInterfaceResolver,
    revoked: RevokedCredentialsRepository,
    credentials: CredentialsRepository,
  ) {
    this.config = config;
    this.revoked = revoked;
    this.credentials = credentials;
  }

  // Fail fast on a missing setting or an unreadable TLS file; gRPC itself loads on first use
  async init(): Promise<void> {
    if (!isShadowEnv() || this.config.get("dex.grpc_host")) this.target();
  }

  protected target() {
    const hostname = this.config.get("dex.grpc_host");
    if (!hostname) throw new ServiceUnavailableException("Dex non configuré");
    const port = this.config.get("dex.grpc_port");
    // optional keys need a fallback: config.get() throws on undefined
    const opt = (key: string) => this.config.get(`dex.grpc_${key}`, "") || undefined;
    const tls = {
      tls: this.config.get("dex.grpc_tls", false),
      ca: opt("ca"),
      ca_path: opt("ca_path"),
      cert: opt("cert"),
      cert_path: opt("cert_path"),
      key: opt("key"),
      key_path: opt("key_path"),
    };
    dexCredentialsSpec(tls);
    return { hostname, port, tls };
  }

  protected getClient(): Promise<DexGrpcClient> {
    // the promise is shared so concurrent first calls build one client
    this.#client ??= this.connect().catch((e) => {
      this.#client = undefined;
      throw e;
    });
    return this.#client;
  }

  protected async connect(): Promise<DexGrpcClient> {
    const { hostname, port, tls } = this.target();
    return getDexClient({ hostname, port, credentials: await dexCredentials(tls) });
  }

  async readByOperator(id: number): Promise<DexClientReadResult> {
    const result = await (await this.getClient()).ListPasswords({});
    if (!result.passwords) {
      return [];
    }

    const filtered = result.passwords.map((p) => {
      const [role, operator_id] = p.username?.split(":") || [];
      return {
        token_id: p.email,
        operator_id: parseInt(operator_id),
        role: role as CredentialsRole,
      };
    }).filter((p) => p.operator_id === id);

    return filtered;
  }

  async readWithMeta(id: number): Promise<CredentialsWithMeta[]> {
    const keys = await this.readByOperator(id);
    const metas = await this.credentials.findByTokenIds(keys.flatMap((k) => k.token_id ? [k.token_id] : []));

    return keys.map((k) => {
      const m = k.token_id ? metas.get(k.token_id) : undefined;
      return {
        ...k,
        label: m?.label ?? null,
        created_at: m?.created_at?.toISOString() ?? null,
        last_used_at: m?.last_used_at?.toISOString() ?? null,
        created_by: creatorOf(m),
      };
    });
  }

  async createForOperator(
    operator_id: number,
    meta: { label: string | null; created_by: number | null } = { label: null, created_by: null },
    actor: CredentialsActor = {},
    role = "operator.application",
  ): Promise<DexClientCreateResult> {
    let key: string | undefined;
    try {
      if ((await this.readByOperator(operator_id)).length >= MAX_KEYS_PER_OPERATOR) {
        throw new ConflictException(`At most ${MAX_KEYS_PER_OPERATOR} API keys per operator`);
      }

      const access_key = v4();
      key = access_key;
      const secret_key = randomString();
      const hash = new TextEncoder().encode(await bcrypt_hash(secret_key));

      // Row first: a key in Dex without a row would lose its label and creator
      await this.credentials.create({ token_id: access_key, operator_id, ...meta });
      try {
        await (await this.getClient()).CreatePassword({
          password: {
            email: access_key,
            username: `${role}:${operator_id}`,
            hash,
            userId: access_key,
          },
        });
      } catch (e) {
        await this.credentials.delete([access_key]).catch((err) =>
          log.warn("metadata cleanup failed", { operator_id, key: keyRef(access_key), error: errorCode(err) })
        );
        throw e;
      }

      logCredentialsEvent({ action: "create", outcome: "success", operator_id, key, actor });
      return { access_key, secret_key };
    } catch (e) {
      logCredentialsEvent({ action: "create", outcome: "failure", operator_id, key, actor, error: errorCode(e) });
      throw e;
    }
  }

  async deleteByOperator(operator_id: number, token_id: string, audit: DeleteAudit): Promise<DexClientDeleteResult> {
    const tokens = await this.readByOperator(operator_id);

    const exists = tokens.find((t) => t.operator_id === operator_id && t.token_id === token_id);
    if (!exists) {
      const e = new NotFoundException(`[DexClient] Token with id ${token_id} not found for operator ${operator_id}`);
      logCredentialsEvent({
        action: "delete",
        outcome: "failure",
        operator_id,
        key: token_id,
        ...audit,
        error: errorCode(e),
      });
      throw e;
    }

    await this.revokeAndDelete(operator_id, [token_id], audit);
  }

  async deleteAllByOperator(operator_id: number, audit: DeleteAudit): Promise<void> {
    const tokens = await this.readByOperator(operator_id);
    await this.revokeAndDelete(operator_id, tokens.flatMap((t) => t.token_id ? [t.token_id] : []), audit);
  }

  // Revoke first: if Dex fails, issued tokens are already refused
  protected async revokeAndDelete(operator_id: number, tokenIds: string[], audit: DeleteAudit): Promise<void> {
    const event = { action: "delete", operator_id, ...audit } as const;
    try {
      await this.revoked.revoke(tokenIds);
    } catch (e) {
      for (const key of tokenIds) logCredentialsEvent({ ...event, outcome: "failure", key, error: errorCode(e) });
      throw e;
    }

    const client = await this.getClient();
    for (const [i, email] of tokenIds.entries()) {
      try {
        await client.DeletePassword({ email });
      } catch (e) {
        // the remaining keys stay revoked with no expiry until a retry deletes them
        logCredentialsEvent({
          ...event,
          outcome: "failure",
          key: email,
          remaining: tokenIds.length - i,
          error: errorCode(e),
        });
        throw e;
      }
      logCredentialsEvent({ ...event, outcome: "success", key: email });

      try {
        await this.credentials.delete([email]);
      } catch (e) {
        log.warn("metadata delete failed", { operator_id, key: keyRef(email), error: errorCode(e) });
      }

      try {
        await this.revoked.expire([email]);
      } catch (e) {
        // the key is gone from Dex: a mark left without expiry is harmless
        log.warn("revocation expiry failed", { operator_id, key: keyRef(email), error: errorCode(e) });
      }
    }
  }
}
