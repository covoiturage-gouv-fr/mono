import { errorCode, taggedLogger } from "@/lib/logger/tagged.ts";
import { asyncHandler } from "@/pdc/proxy/helpers/asyncHandler.ts";
import { UserRepository } from "@/pdc/services/auth/providers/UserRepository.ts";
import { UserScopeRepository } from "@/pdc/services/auth/providers/UserScopeRepository.ts";
import { Request, Response } from "dep:express";
import { calculateJwkThumbprint, exportJWK, importPKCS8, type JWK, type KeyLike, SignJWT } from "dep:jose";

// Jetons courts pour api-datalake (ADR 0015 de l'infra) : l'utilisateur en session y lit les
// statistiques de ses campagnes. api-datalake les vérifie avec le JWKS servi ci-dessous.
export const DATALAKE_AUDIENCE = "api-datalake";
export const DATALAKE_TOKEN_TTL_SECONDS = 600;

export type TokenUser = {
  _id: number;
  role: string;
  operator_id?: number | null;
  territory_id?: number | null;
};

export class DatalakeTokenSigner {
  private constructor(
    private privateKey: KeyLike,
    private publicJwk: JWK,
    private issuer: string,
  ) {}

  static async fromPem(pem: string, issuer: string): Promise<DatalakeTokenSigner> {
    const privateKey = await importPKCS8(pem, "RS256", { extractable: true });
    const { kty, n, e } = await exportJWK(privateKey);
    const publicJwk: JWK = { kty, n, e };
    publicJwk.kid = await calculateJwkThumbprint(publicJwk);
    return new DatalakeTokenSigner(privateKey, { ...publicJwk, alg: "RS256", use: "sig" }, issuer);
  }

  sign(user: TokenUser): Promise<string> {
    // Même forme de `name` que les jetons Dex : "<role>:<operator_id>", 0 sans opérateur.
    return new SignJWT({
      name: `${user.role}:${user.operator_id ?? 0}`,
      territory_id: user.territory_id ?? null,
    })
      .setProtectedHeader({ alg: "RS256", kid: this.publicJwk.kid })
      .setIssuer(this.issuer)
      .setAudience(DATALAKE_AUDIENCE)
      .setSubject(String(user._id))
      .setIssuedAt()
      .setExpirationTime(`${DATALAKE_TOKEN_TTL_SECONDS}s`)
      .sign(this.privateKey);
  }

  jwks(): { keys: JWK[] } {
    return { keys: [this.publicJwk] };
  }
}

const tokenLog = taggedLogger("[datalake-token]");

/** Clé absente ou illisible : l'API démarre quand même, sans émettre de jeton. */
export async function loadDatalakeSigner(pem: string, issuer: string): Promise<DatalakeTokenSigner | undefined> {
  if (!pem) {
    tokenLog.warn("APP_TOKEN_SIGNING_KEY absent, /auth/token disabled");
    return undefined;
  }
  try {
    return await DatalakeTokenSigner.fromPem(pem, issuer);
  } catch (e) {
    tokenLog.error("invalid APP_TOKEN_SIGNING_KEY, /auth/token disabled", { error: errorCode(e) });
    return undefined;
  }
}

/**
 * Jeton pour le contexte actif de la session. Le rôle est relu en base et le périmètre actif
 * revalidé comme dans /auth/context : un droit retiré ne survit pas dans un nouveau jeton.
 */
export function tokenRoute(
  signer: DatalakeTokenSigner | undefined,
  userRepository: UserRepository,
  userScopeRepository: UserScopeRepository,
) {
  return asyncHandler(async (req: Request, res: Response) => {
    const user = req.session?.user as TokenUser | undefined;
    const account = user ? await userRepository.findById(user._id) : null;
    if (!user || !account) return res.status(401).json({ error: "unauthorized" });
    if (!signer) return res.status(503).json({ error: "token signing unavailable" });

    const { operator_id = null, territory_id = null } = user;
    const inScope = operator_id != null
      ? await userScopeRepository.userHasOperator(account._id, operator_id)
      : territory_id != null
      ? await userScopeRepository.userHasTerritory(account._id, territory_id)
      : true;
    if (!inScope) return res.status(403).json({ error: "forbidden" });

    res.set("Cache-Control", "no-store");
    const token = await signer.sign({ _id: account._id, role: account.role, operator_id, territory_id });
    return res.json({ token, expires_in: DATALAKE_TOKEN_TTL_SECONDS });
  });
}

export function jwksRoute(signer: DatalakeTokenSigner | undefined) {
  return (_req: Request, res: Response) => {
    res.set("Cache-Control", "public, max-age=300");
    return res.json(signer ? signer.jwks() : { keys: [] });
  };
}
