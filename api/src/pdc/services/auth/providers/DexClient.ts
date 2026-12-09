import {
  ConfigInterfaceResolver,
  ConflictException,
  InitHookInterface,
  NotFoundException,
  provider,
} from "@/ilos/common/index.ts";
import { bcrypt_hash } from "@/lib/crypto/index.ts";
import { errorCode, taggedLogger } from "@/lib/logger/tagged.ts";
import { randomString, v4 } from "@/lib/uuid/index.ts";
import { dexCredentials } from "@/pdc/services/auth/dex/credentials.ts";
import { DexGrpcClient, getDexClient } from "@/pdc/services/auth/dex/getDexClient.ts";
import {
  CredentialsRole,
  DexClientCreateResult,
  DexClientDeleteResult,
  DexClientReadResult,
} from "../dto/Credentials.ts";
import { keyRef, RevokedCredentialsRepository } from "./RevokedCredentialsRepository.ts";

const log = taggedLogger("[credentials]");

export const MAX_KEYS_PER_OPERATOR = 20;

@provider()
export class DexClient implements InitHookInterface {
  #client: DexGrpcClient | undefined;

  constructor(
    protected config: ConfigInterfaceResolver,
    protected revoked: RevokedCredentialsRepository,
  ) {}

  async init(): Promise<void> {
    await this.getClient();
  }

  protected async getClient() {
    if (this.#client) {
      return this.#client;
    }

    const hostname = this.config.get("dex.grpc_host");
    const port = this.config.get("dex.grpc_port");
    // optional keys need a fallback: config.get() throws on undefined
    const opt = (key: string) => this.config.get(`dex.grpc_${key}`, "") || undefined;
    const credentials = dexCredentials({
      tls: this.config.get("dex.grpc_tls", false),
      ca: opt("ca"),
      ca_path: opt("ca_path"),
      cert: opt("cert"),
      cert_path: opt("cert_path"),
      key: opt("key"),
      key_path: opt("key_path"),
    });
    this.#client = getDexClient({ hostname, port, credentials });

    return this.#client;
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

  async createForOperator(operator_id: number, role = "operator.application"): Promise<DexClientCreateResult> {
    if ((await this.readByOperator(operator_id)).length >= MAX_KEYS_PER_OPERATOR) {
      throw new ConflictException(`At most ${MAX_KEYS_PER_OPERATOR} API keys per operator`);
    }

    const access_key = v4();
    const secret_key = randomString();
    const hash = new TextEncoder().encode(await bcrypt_hash(secret_key));

    await (await this.getClient()).CreatePassword({
      password: {
        email: access_key,
        username: `${role}:${operator_id}`,
        hash,
        userId: access_key,
      },
    });

    return { access_key, secret_key };
  }

  async deleteByOperator(operator_id: number, token_id: string): Promise<DexClientDeleteResult> {
    const tokens = await this.readByOperator(operator_id);

    const exists = tokens.find((t) => t.operator_id === operator_id && t.token_id === token_id);
    if (!exists) {
      throw new NotFoundException(`[DexClient] Token with id ${token_id} not found for operator ${operator_id}`);
    }

    await this.revokeAndDelete(operator_id, [token_id]);
  }

  async deleteAllByOperator(operator_id: number): Promise<void> {
    const tokens = await this.readByOperator(operator_id);
    await this.revokeAndDelete(operator_id, tokens.flatMap((t) => t.token_id ? [t.token_id] : []));
  }

  // Revoke first: if Dex fails, issued tokens are already refused
  protected async revokeAndDelete(operator_id: number, tokenIds: string[]): Promise<void> {
    log.info("revoke", { operator_id, keys: tokenIds.length });
    try {
      await this.revoked.revoke(tokenIds);
    } catch (e) {
      log.error("revoke failed", { operator_id, keys: tokenIds.length, error: errorCode(e) });
      throw e;
    }

    const client = await this.getClient();
    for (const [i, email] of tokenIds.entries()) {
      try {
        await client.DeletePassword({ email });
      } catch (e) {
        // the remaining keys stay revoked with no expiry until a retry deletes them
        log.error("dex delete failed", {
          operator_id,
          key: keyRef(email),
          remaining: tokenIds.length - i,
          error: errorCode(e),
        });
        throw e;
      }
      log.info("key deleted", { operator_id, key: keyRef(email) });

      try {
        await this.revoked.expire([email]);
      } catch (e) {
        // the key is gone from Dex: a mark left without expiry is harmless
        log.warn("revocation expiry failed", { operator_id, key: keyRef(email), error: errorCode(e) });
      }
    }
  }
}
