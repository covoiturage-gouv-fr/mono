import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { createHash } from "node:crypto";
import { exportJWK, generateKeyPair, SignJWT } from "jose";
import * as client from "openid-client";
import { ConfigInterfaceResolver } from "#/ilos/common/index.ts";
import { UserRepository } from "#/pdc/services/auth/providers/UserRepository.ts";
import {
  MFA_ACR_VALUES,
  mfaClaimsParameter,
  PROCONNECT_SCOPE,
  ProConnectOIDCProvider,
} from "./ProConnectOIDCProvider.ts";

let server: Server;
let baseUrl: string;
let signingKey: CryptoKey;
let jwk: Record<string, unknown>;
// Dernier échange de code reçu par le faux endpoint /token
let lastTokenForm: URLSearchParams | undefined;
const challenges = new Map<string, string>();
const nonces = new Map<string, string>();
const sha256b64url = (v: string) => createHash("sha256").update(v).digest("base64url");

const REDIRECT = "http://localhost:8080/auth/login/callback";
const LOGOUT_REDIRECT = "http://localhost:8080/auth/logout/callback";

// L'écoute locale est en HTTP : l'option de la bibliothèque n'est activée que dans ces tests.
class LocalDiscoveryProvider extends ProConnectOIDCProvider {
  protected override async getConfig() {
    this.clientConfig = await client.discovery(new URL(baseUrl), "client-id", "client-secret", undefined, {
      execute: [client.allowInsecureRequests],
    });
  }
}

function makeProvider(requireMfa: boolean) {
  const values: Record<string, unknown> = {
    "proconnect.enabled": true,
    "proconnect.require_mfa": requireMfa,
    "proconnect.redirect_url": REDIRECT,
    "proconnect.logout_redirect_url": LOGOUT_REDIRECT,
  };
  const config = { get: (k: string) => values[k] } as unknown as ConfigInterfaceResolver;
  return new LocalDiscoveryProvider(config, {} as UserRepository);
}

describe("ProConnectOIDCProvider (discovery locale)", () => {
  before(async () => {
    const keys = await generateKeyPair("RS256");
    signingKey = keys.privateKey;
    jwk = { ...(await exportJWK(keys.publicKey)), kid: "k1", alg: "RS256", use: "sig" };
    server = createServer(async (req, res) => {
      if (req.url === "/jwks") {
        res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ keys: [jwk] }));
        return;
      }
      if (req.url === "/token" && req.method === "POST") {
        let body = "";
        for await (const chunk of req) body += chunk;
        const form = new URLSearchParams(body);
        lastTokenForm = form;
        const code = form.get("code")!;
        const verifier = form.get("code_verifier");
        if (!verifier || sha256b64url(verifier) !== challenges.get(code)) {
          res.writeHead(400, { "content-type": "application/json" }).end(JSON.stringify({ error: "invalid_grant" }));
          return;
        }
        const id_token = await new SignJWT({ nonce: nonces.get(code), acr: "eidas1-mfa" })
          .setProtectedHeader({ alg: "RS256", kid: "k1" })
          .setIssuer(baseUrl).setAudience("client-id").setSubject("sub-1")
          .setIssuedAt().setExpirationTime("5m").sign(signingKey);
        res.writeHead(200, { "content-type": "application/json" })
          .end(JSON.stringify({ access_token: "at", token_type: "Bearer", id_token }));
        return;
      }
      if (req.url !== "/.well-known/openid-configuration") {
        res.writeHead(404).end("not found");
        return;
      }
      res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({
        issuer: baseUrl,
        authorization_endpoint: `${baseUrl}/authorize`,
        token_endpoint: `${baseUrl}/token`,
        userinfo_endpoint: `${baseUrl}/userinfo`,
        end_session_endpoint: `${baseUrl}/session/end`,
        jwks_uri: `${baseUrl}/jwks`,
        response_types_supported: ["code"],
        subject_types_supported: ["public"],
        id_token_signing_alg_values_supported: ["RS256"],
        code_challenge_methods_supported: ["S256"],
      }));
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  after(async () => {
    await new Promise((resolve) => server.close(resolve));
  });

  it("construit l'URL d'autorisation avec scope, state, nonce, redirect_uri et claims MFA", async () => {
    const { redirectUrl, state, nonce } = await makeProvider(true).getLoginUrl();
    assert.deepStrictEqual(redirectUrl.origin + redirectUrl.pathname, `${baseUrl}/authorize`);
    const p = redirectUrl.searchParams;
    assert.deepStrictEqual(p.get("client_id"), "client-id");
    assert.deepStrictEqual(p.get("redirect_uri"), REDIRECT);
    assert.deepStrictEqual(p.get("scope"), PROCONNECT_SCOPE);
    assert.deepStrictEqual(p.get("state"), state);
    assert.deepStrictEqual(p.get("nonce"), nonce);
    assert.deepStrictEqual(p.get("claims"), mfaClaimsParameter(MFA_ACR_VALUES));
    assert.match(state, /^[\w-]{20,}$/);
    assert.match(nonce, /^[\w-]{20,}$/);
  });

  it("n'envoie pas de claims sans exigence MFA", async () => {
    const { redirectUrl } = await makeProvider(false).getLoginUrl();
    assert.deepStrictEqual(redirectUrl.searchParams.has("claims"), false);
  });

  it("génère un state et un nonce différents à chaque appel", async () => {
    const provider = makeProvider(true);
    const a = await provider.getLoginUrl();
    const b = await provider.getLoginUrl();
    assert.notDeepStrictEqual(a.state, b.state);
    assert.notDeepStrictEqual(a.nonce, b.nonce);
  });

  it("envoie un code_challenge S256 dérivé du code_verifier renvoyé", async () => {
    const { redirectUrl, codeVerifier } = await makeProvider(true).getLoginUrl();
    const p = redirectUrl.searchParams;
    assert.deepStrictEqual(p.get("code_challenge_method"), "S256");
    assert.match(codeVerifier, /^[\w-]{43,}$/);
    assert.deepStrictEqual(p.get("code_challenge"), sha256b64url(codeVerifier));
  });

  it("génère un code_verifier différent à chaque appel", async () => {
    const provider = makeProvider(true);
    const a = await provider.getLoginUrl();
    const b = await provider.getLoginUrl();
    assert.notDeepStrictEqual(a.codeVerifier, b.codeVerifier);
  });

  it("échange le code avec le code_verifier de la tentative", async () => {
    const provider = makeProvider(true);
    const { redirectUrl, state, nonce, codeVerifier } = await provider.getLoginUrl();
    challenges.set("code-ok", redirectUrl.searchParams.get("code_challenge")!);
    nonces.set("code-ok", nonce);
    const callback = new URL(`${REDIRECT}?code=code-ok&state=${state}`);

    const tokens = await provider.getToken(callback, nonce, state, codeVerifier);

    assert.deepStrictEqual(tokens.claims()?.sub, "sub-1");
    assert.deepStrictEqual(lastTokenForm?.get("code_verifier"), codeVerifier);
  });

  it("envoie le redirect_uri configuré, quel que soit l'hôte de la requête reçue", async () => {
    const provider = makeProvider(true);
    const { redirectUrl, state, nonce, codeVerifier } = await provider.getLoginUrl();
    challenges.set("code-host", redirectUrl.searchParams.get("code_challenge")!);
    nonces.set("code-host", nonce);
    const callback = new URL(`http://autre.example/x/auth/login/callback?code=code-host&state=${state}`);

    await provider.getToken(callback, nonce, state, codeVerifier);

    assert.deepStrictEqual(lastTokenForm?.get("redirect_uri"), REDIRECT);
  });

  it("refuse l'échange si le code_verifier ne correspond pas au code_challenge", async () => {
    const provider = makeProvider(true);
    const { redirectUrl, state, nonce } = await provider.getLoginUrl();
    challenges.set("code-bad", redirectUrl.searchParams.get("code_challenge")!);
    nonces.set("code-bad", nonce);
    const callback = new URL(`${REDIRECT}?code=code-bad&state=${state}`);

    await assert.rejects(provider.getToken(callback, nonce, state, client.randomPKCECodeVerifier()));
  });

  it("construit l'URL de déconnexion", async () => {
    const { redirectUrl, state } = await makeProvider(true).getLogoutUrl("id-token-value");
    assert.deepStrictEqual(redirectUrl.origin + redirectUrl.pathname, `${baseUrl}/session/end`);
    const p = redirectUrl.searchParams;
    assert.deepStrictEqual(p.get("id_token_hint"), "id-token-value");
    assert.deepStrictEqual(p.get("post_logout_redirect_uri"), LOGOUT_REDIRECT);
    assert.deepStrictEqual(p.get("state"), state);
  });

  it("n'envoie pas id_token_hint sans jeton d'identité en session", async () => {
    const { redirectUrl } = await makeProvider(true).getLogoutUrl(undefined);
    const p = redirectUrl.searchParams;
    assert.deepStrictEqual(p.has("id_token_hint"), false);
    assert.deepStrictEqual(p.get("post_logout_redirect_uri"), LOGOUT_REDIRECT);
  });
});
