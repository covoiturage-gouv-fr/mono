import {
  ConfigInterfaceResolver,
  type InitHookInterface,
  provider,
  ServiceUnavailableException,
} from "#/ilos/common/index.ts";
import { auditLog } from "#/pdc/proxy/audit.ts";
import { UserRepository } from "#/pdc/services/auth/providers/UserRepository.ts";
import type { createRemoteJWKSet } from "jose";
import * as client from "openid-client";
import { getPermissions } from "../config/permissions.ts";
import { errorCode, type Masked, maskEmail, maskSiren, proconnectLog } from "./proconnectLog.ts";

// Niveaux acr ProConnect valant double authentification.
// https://partenaires.proconnect.gouv.fr/docs/fournisseur-service/double_authentification
export const MFA_ACR_VALUES = Object.freeze(["eidas0-mfa", "eidas1-mfa", "eidas2", "eidas3"]);

// idp_id (fournisseur d'identité utilisé) : lien avec le support ProConnect dans les logs [proconnect].
export const PROCONNECT_SCOPE = "openid email siret given_name usual_name idp_id";

export class MfaRequiredError extends Error {
  public readonly acr?: string;
  override name = "MfaRequiredError";
  constructor(message: string, acr?: string) {
    super(message);
    this.acr = acr;
  }
}

// Paramètre `claims` de /authorize : exige un acr MFA (ProConnect enrôle l'agent sinon).
export function mfaClaimsParameter(values: readonly string[]): string {
  return JSON.stringify({ id_token: { acr: { essential: true, values } } });
}

// Gate MFA fail-closed : l'acr rendu par ProConnect doit figurer dans les niveaux MFA.
export function failsMfaCheck(acr: unknown, values: readonly string[]): boolean {
  return typeof acr !== "string" || !values.includes(acr);
}

export type LocalUserRefusal =
  | "not_found"
  | "anonymous_role"
  | "no_login_siren"
  | "siren_mismatch"
  | "no_scope"
  | "sub_mismatch"
  | "sub_taken"
  | "missing_claims"
  | "db_error";

type LoginIdentifiers = { login_siret?: string | null; login_siren?: string | null; role: string };

// Gate ProConnect fail-closed : SIREN(ProConnect) doit égaler les 9 premiers chiffres de login_siret,
// à défaut login_siren (comptes non migrés). registry.admin bypass.
export function sirenRefusal(
  proconnect: { siren: string },
  user: LoginIdentifiers,
): "no_login_siren" | "siren_mismatch" | null {
  if (user.role === "registry.admin") return null; // admin : bypass du gate
  const loginSiren = (user.login_siret?.trim() || user.login_siren?.trim())?.substring(0, 9);
  if (!loginSiren) return "no_login_siren"; // fail-closed explicite : pas d'identifiant de connexion, jamais de String(null)
  return proconnect.siren.substring(0, 9) !== loginSiren ? "siren_mismatch" : null;
}

export function failsSirenCheck(
  proconnect: { siren: string },
  user: LoginIdentifiers,
): boolean {
  return sirenRefusal(proconnect, user) !== null;
}

type AuthenticatedUser = NonNullable<Awaited<ReturnType<UserRepository["authenticateByEmail"]>>>;
export type ProConnectLocalUser = AuthenticatedUser & { name?: string; permissions: string[] };
export type LocalUserResult =
  | { user: ProConnectLocalUser }
  | { user: null; reason: LocalUserRefusal; error?: string };
export type ProConnectUserInfo = {
  user: ProConnectLocalUser | null;
  reason?: LocalUserRefusal;
  error?: string;
  idp_id?: string;
  email: Masked;
  siren: Masked;
  has_email: boolean;
  has_siret: boolean;
};

export class ProConnectOIDCProvider implements InitHookInterface {
  static readonly ilos = provider();
  static readonly inject = [ConfigInterfaceResolver, UserRepository] as const;

  protected config: ConfigInterfaceResolver;
  private userRepository: UserRepository;
  #enabled = false;
  protected JWKS: ReturnType<typeof createRemoteJWKSet> | undefined;
  protected clientConfig: client.Configuration | undefined;

  constructor(
    config: ConfigInterfaceResolver,
    userRepository: UserRepository,
  ) {
    this.config = config;
    this.userRepository = userRepository;
    this.#enabled = this.config.get("proconnect.enabled");
  }

  async #configure(fail = true): Promise<void> {
    if (!this.#enabled) {
      // shadow sans PROCONNECT_BASE_URL : service absent, pas une erreur applicative
      if (fail && !this.config.get("proconnect.base_url", null)) {
        throw new ServiceUnavailableException("ProConnect non configuré");
      }
      const msg = "[proconnect] is disabled! Use PROCONNECT_ENABLED=true to enable";

      if (fail) {
        throw new Error(msg);
      }

      proconnectLog.warn("disabled");
      return;
    }

    const start = performance.now();
    try {
      await this.getConfig();
      proconnectLog.info("discovery ok", { ms: Math.round(performance.now() - start) });
    } catch (e) {
      proconnectLog.warn("discovery failed", { ms: Math.round(performance.now() - start), error: errorCode(e) });
      // Au démarrage (fail=false) : un ProConnect injoignable ne doit pas empêcher l'API de
      // démarrer. La découverte est rejouée à la première connexion, où l'échec reste bloquant.
      if (fail) throw e;
    }
  }

  async init(): Promise<void> {
    if (this.#enabled && !this.config.get("proconnect.require_mfa")) {
      proconnectLog.warn("mfa not enforced");
    }

    await this.#configure(false);
  }

  protected async getConfig() {
    const clientId = this.config.get("proconnect.client_id");
    const clientSecret = this.config.get("proconnect.client_secret");
    const server = this.config.get("proconnect.base_url");

    this.clientConfig = await client.discovery(
      server,
      clientId,
      clientSecret,
    );
  }

  async getLoginUrl() {
    await this.#configure();

    const redirect_uri = this.config.get("proconnect.redirect_url");
    const state = client.randomState();
    const nonce = client.randomNonce();
    const codeVerifier = client.randomPKCECodeVerifier();

    const parameters: Record<string, string> = {
      redirect_uri,
      scope: PROCONNECT_SCOPE,
      nonce,
      state,
      code_challenge: await client.calculatePKCECodeChallenge(codeVerifier),
      code_challenge_method: "S256",
    };

    if (this.config.get("proconnect.require_mfa")) {
      parameters.claims = mfaClaimsParameter(MFA_ACR_VALUES);
    }

    const redirectUrl: URL = client.buildAuthorizationUrl(this.clientConfig!, parameters);
    return { redirectUrl, state, nonce, codeVerifier };
  }

  async getToken(url: URL, expectedNonce: string, expectedState: string, pkceCodeVerifier: string) {
    await this.#configure();

    // Seuls les paramètres viennent de la requête : le redirect_uri dérive de la configuration.
    const callback = new URL(this.config.get("proconnect.redirect_url"));
    callback.search = url.search;
    const tokens = await client.authorizationCodeGrant(this.clientConfig!, callback, {
      expectedNonce,
      expectedState,
      pkceCodeVerifier,
      idTokenExpected: true,
    });

    // La demande `claims` ne garantit rien : on revérifie l'acr rendu.
    if (this.config.get("proconnect.require_mfa")) {
      const acr = tokens.claims()?.acr;
      if (failsMfaCheck(acr, MFA_ACR_VALUES)) {
        throw new MfaRequiredError(
          `[proconnect] double authentification requise (acr=${acr})`,
          typeof acr === "string" ? acr : undefined,
        );
      }
    }

    return tokens;
  }

  // issuer : idp_id des claims du jeton, à défaut iss ; l'idp_id de userinfo prime.
  async getUserInfo(accessToken: string, sub: string, issuer?: string): Promise<ProConnectUserInfo> {
    await this.#configure();

    const userInfo = await client.fetchUserInfo(this.clientConfig!, accessToken, sub);
    const email = typeof userInfo.email === "string" ? userInfo.email : "";
    const siret = typeof userInfo.siret === "string" ? userInfo.siret : "";
    const trace = {
      email: maskEmail(email),
      siren: maskSiren(siret),
      has_email: !!email,
      has_siret: !!siret,
      ...(typeof userInfo.idp_id === "string" ? { idp_id: userInfo.idp_id } : {}),
    };

    if (!email || !siret) return { ...trace, user: null, reason: "missing_claims" };

    const identity = { sub, issuer: trace.idp_id ?? issuer };
    const res = await this.getLocalUser(
      email,
      siret,
      identity,
      userInfo.given_name,
      userInfo.usual_name as string | undefined,
    );
    return { ...trace, ...res };
  }

  protected async getLocalUser(
    email: string,
    siret: string,
    identity: { sub: string; issuer?: string },
    given_name?: string,
    family_name?: string,
  ): Promise<LocalUserResult> {
    try {
      const user = await this.userRepository.authenticateByEmail(email);
      if (!user) return { user: null, reason: "not_found" };
      // role est un varchar libre : un compte « anonymous » en base ne doit pas ouvrir de session
      if (user.role === "anonymous") return { user: null, reason: "anonymous_role" };

      const reason = sirenRefusal({ siren: siret.substring(0, 9) }, user);
      if (reason) return { user: null, reason };

      // Tous les rattachements pointent vers des organismes supprimés : pas de session sans périmètre.
      if (!user.role.startsWith("registry.") && user.scopes.length === 0) return { user: null, reason: "no_scope" };

      const link = await this.userRepository.linkProConnect(user._id, identity.sub, identity.issuer);
      if (link === "mismatch" || link === "taken") {
        auditLog.warn(`auth:proconnect_sub_${link}`, {
          outcome: "refused",
          transport: "http",
          user_id: user._id,
          role: user.role,
          idp_id: identity.issuer,
        });
        return { user: null, reason: link === "mismatch" ? "sub_mismatch" : "sub_taken" };
      }
      if (link === "linked") {
        auditLog.info("auth:proconnect_link", {
          outcome: "ok",
          transport: "http",
          user_id: user._id,
          idp_id: identity.issuer,
        });
      }

      return {
        user: {
          ...user,
          ...(given_name || family_name) ? { name: given_name + " " + family_name } : {},
          permissions: getPermissions(user.role),
        },
      };
    } catch (e) {
      return { user: null, reason: "db_error", error: errorCode(e) };
    }
  }

  async getLogoutUrl(idToken: string | undefined) {
    await this.#configure();

    const state = client.randomState();
    const redirect = this.config.get("proconnect.logout_redirect_url");
    const redirectUrl = client.buildEndSessionUrl(this.clientConfig!, {
      post_logout_redirect_uri: redirect,
      ...(idToken ? { id_token_hint: idToken } : {}),
      state,
    });
    return { state, redirectUrl };
  }
}
