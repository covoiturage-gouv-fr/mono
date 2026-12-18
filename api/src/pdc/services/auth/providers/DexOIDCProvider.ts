import {
  ConfigInterfaceResolver,
  type InitHookInterface,
  provider,
  ServiceUnavailableException,
  UnauthorizedException,
} from "#/ilos/common/index.ts";
import { isShadowEnv } from "#/lib/env/hardened.ts";
import { RedisConnection } from "#/ilos/connection-redis/index.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import { CredentialsRepository } from "#/pdc/services/auth/providers/CredentialsRepository.ts";
import {
  keyRef,
  REVOCATION_TTL_SECONDS,
  RevokedCredentialsRepository,
} from "#/pdc/services/auth/providers/RevokedCredentialsRepository.ts";
import { Buffer } from "node:buffer";
import { createRemoteJWKSet, errors, jwtVerify } from "jose";

const dexLog = taggedLogger("[dex]");

const USED_TTL_SECONDS = 3600;
const DEX_TOKEN_TIMEOUT_MS = 5000;

const { JOSEError, JWKSTimeout } = errors;

/**
 * Translate a token-verification failure into the right HTTP semantics:
 * - a JWKS timeout means OUR auth backend (Dex) is unreachable → 503 (retryable);
 * - any other jose error means the client's token cannot be trusted → 401;
 * - anything else (non-jose) is left untouched.
 */
export function toVerificationError(err: unknown): unknown {
  if (err instanceof JWKSTimeout) {
    return new ServiceUnavailableException();
  }
  if (err instanceof JOSEError) {
    return new UnauthorizedException("Jeton invalide");
  }
  return err;
}

/**
 * Parse the Dex token subject, expected as "<role>:<operator_id>"
 * (e.g. "operator.admin:1", "registry.admin:0").
 *
 * A validly-signed token whose subject does not match this shape cannot be
 * trusted to identify an operator → reject as 401 rather than silently
 * producing an operator_id of NaN.
 */
export function parseTokenSubject(name: unknown): { role: string; operator_id: number } {
  const [role, operatorId, ...rest] = (typeof name === "string" ? name : "").split(":");
  const operator_id = /^\d+$/.test(operatorId ?? "") ? Number(operatorId) : NaN;
  if (!role || rest.length > 0 || !Number.isSafeInteger(operator_id)) {
    throw new UnauthorizedException("Malformed token subject");
  }
  return { role, operator_id };
}

// Algorithmes de signature acceptés pour les jetons Dex (env DEX_JWT_ALGORITHMS, séparés par des virgules).
const DEFAULT_JWT_ALGORITHMS = ["RS256"];

export class DexOIDCProvider implements InitHookInterface {
  static readonly ilos = provider();
  static readonly inject = [
    ConfigInterfaceResolver,
    RevokedCredentialsRepository,
    CredentialsRepository,
    RedisConnection,
  ] as const;

  protected config: ConfigInterfaceResolver;
  protected revoked: RevokedCredentialsRepository;
  protected credentials: CredentialsRepository;
  protected redis: RedisConnection;
  protected JWKS: ReturnType<typeof createRemoteJWKSet> | undefined;

  constructor(
    config: ConfigInterfaceResolver,
    revoked: RevokedCredentialsRepository,
    credentials: CredentialsRepository,
    redis: RedisConnection,
  ) {
    this.config = config;
    this.revoked = revoked;
    this.credentials = credentials;
    this.redis = redis;
  }

  async init(): Promise<void> {
    if (!isShadowEnv() || this.config.get("dex.base_url")) this.getJWKS();
  }

  protected getJWKS() {
    if (this.JWKS) {
      return this.JWKS;
    }
    const authBaseUrl = this.dexBaseUrl();
    this.JWKS = createRemoteJWKSet(new URL(`${authBaseUrl}/keys`));
    return this.JWKS;
  }

  async verifyToken(token: string) {
    try {
      const clientId = this.config.get("dex.client_id");
      const authBaseUrl = this.config.get("dex.base_url");
      const { payload } = await jwtVerify<{ name: string; email: string }>(token, this.getJWKS(), {
        issuer: authBaseUrl,
        audience: clientId,
        algorithms: this.config.get("dex.jwt_algorithms", DEFAULT_JWT_ALGORITHMS),
        // a longer Dex expiry would outlive the revocation mark
        maxTokenAge: REVOCATION_TTL_SECONDS,
      });

      const { role, operator_id } = parseTokenSubject(payload.name);
      if (typeof payload.email !== "string" || !payload.email) {
        dexLog.warn("token rejected", { error: "missing_email", operator_id });
        throw new UnauthorizedException("Malformed token");
      }
      // A Redis failure rejects the call rather than letting a revoked key through
      let revoked: boolean;
      try {
        revoked = await this.revoked.isRevoked(payload.email);
      } catch (e) {
        dexLog.error("revocation check failed", { operator_id, error: errorCode(e) });
        throw e;
      }
      if (revoked) {
        dexLog.warn("token rejected", { error: "revoked", operator_id, key: keyRef(payload.email) });
        throw new UnauthorizedException("Revoked credentials");
      }

      this.recordUse(payload.email, operator_id);

      return {
        operator_id,
        role,
        token_id: payload.email,
      };
    } catch (err: unknown) {
      // Surface why verification failed (signature, issuer, expiry, ...) for
      // support without leaking it to the client, then translate the error.
      if (err instanceof JWKSTimeout) {
        dexLog.warn("jwks unavailable", { error: err.code });
      } else if (err instanceof JOSEError) {
        dexLog.warn("token rejected", {
          error: err.code,
          claim: err instanceof errors.JWTClaimValidationFailed ? err.claim : undefined,
        });
      }

      throw toVerificationError(err);
    }
  }

  // Fire-and-forget, at most once an hour per key: auth never waits on or fails for it
  protected recordUse(token_id: string, operator_id: number): void {
    this.redis.getClient().set(`auth:used:${token_id}`, "1", "EX", USED_TTL_SECONDS, "NX")
      .then((set) => set ? this.credentials.touch(token_id, operator_id) : undefined)
      .catch((e) => dexLog.warn("last use not recorded", { key: keyRef(token_id), error: errorCode(e) }));
  }

  protected dexBaseUrl(): string {
    const url = this.config.get("dex.base_url");
    if (!url) throw new ServiceUnavailableException("Dex non configuré");
    return url;
  }

  async getToken(access_key: string, secret_key: string): Promise<string> {
    const clientId = this.config.get("dex.client_id");
    const clientSecret = this.config.get("dex.client_secret");
    const authBaseUrl = this.dexBaseUrl();

    const url = new URL("/token", authBaseUrl);
    const form = new URLSearchParams();

    // DEX calls these "username" and "password"...
    form.set("username", access_key);
    form.set("password", secret_key);
    form.set("grant_type", "password");
    form.set("scope", "openid email profile");

    const response = await fetch(url, {
      signal: AbortSignal.timeout(this.config.get("dex.timeout_ms", DEX_TOKEN_TIMEOUT_MS) as number),
      body: form.toString(),
      method: "POST",
      headers: {
        "Content-type": "application/x-www-form-urlencoded",
        "Authorization": `Basic ${Buffer.from(`${clientId}:${clientSecret}`).toString("base64")}`,
      },
    });

    if (!response.ok) {
      dexLog.error("token request failed", { status: response.status });
      throw new Error(response.statusText);
    }

    const json = await response.json() as { access_token: string };
    return json.access_token;
  }
}
