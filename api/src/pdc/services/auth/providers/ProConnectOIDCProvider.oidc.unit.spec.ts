import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import * as client from "dep:openid-client";
import { ConfigInterfaceResolver } from "@/ilos/common/index.ts";
import { UserRepository } from "@/pdc/services/auth/providers/UserRepository.ts";
import {
  MFA_ACR_VALUES,
  mfaClaimsParameter,
  PROCONNECT_SCOPE,
  ProConnectOIDCProvider,
} from "./ProConnectOIDCProvider.ts";

let server: Server;
let baseUrl: string;
let pkce = true;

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
    server = createServer((req, res) => {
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
        ...(pkce ? { code_challenge_methods_supported: ["S256"] } : {}),
      }));
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  after(async () => {
    await new Promise((resolve) => server.close(resolve));
  });

  it("construit l'URL d'autorisation avec scope, state, nonce, redirect_uri et claims MFA", async () => {
    pkce = true;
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

  it("renvoie un state cohérent avec l'URL quand le serveur ne gère pas PKCE", async () => {
    pkce = false;
    try {
      const { redirectUrl, state } = await makeProvider(true).getLoginUrl();
      assert.deepStrictEqual(redirectUrl.searchParams.get("state"), state);
    } finally {
      pkce = true;
    }
  });

  it("construit l'URL de déconnexion", async () => {
    const { redirectUrl, state } = await makeProvider(true).getLogoutUrl("id-token-value");
    assert.deepStrictEqual(redirectUrl.origin + redirectUrl.pathname, `${baseUrl}/session/end`);
    const p = redirectUrl.searchParams;
    assert.deepStrictEqual(p.get("id_token_hint"), "id-token-value");
    assert.deepStrictEqual(p.get("post_logout_redirect_uri"), LOGOUT_REDIRECT);
    assert.deepStrictEqual(p.get("state"), state);
  });
});
