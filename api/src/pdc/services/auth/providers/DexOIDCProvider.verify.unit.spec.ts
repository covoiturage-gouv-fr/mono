import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { assertInstanceOf, assertRejects } from "#/lib/test/assert.ts";
import { createRemoteJWKSet, errors, exportJWK, generateKeyPair, jwtVerify, SignJWT } from "jose";
import { UnauthorizedException } from "#/ilos/common/index.ts";
import { DexOIDCProvider } from "./DexOIDCProvider.ts";

const CLIENT_ID = "rpc-client";

type Alg = "RS256" | "ES256";
const keys = {} as Record<Alg, { privateKey: CryptoKey; kid: string }>;
let server: Server;
let baseUrl: string;

async function sign(
  alg: Alg,
  claims: Record<string, unknown>,
  opts: { iss?: string; aud?: string; iat?: number; exp?: number | string } = {},
) {
  return await new SignJWT(claims)
    .setProtectedHeader({ alg, kid: keys[alg].kid })
    .setIssuer(opts.iss ?? baseUrl)
    .setAudience(opts.aud ?? CLIENT_ID)
    .setIssuedAt(opts.iat)
    .setExpirationTime(opts.exp ?? "5m")
    .sign(keys[alg].privateKey);
}

const verified = {
  name: "operator.admin:1",
  email: "key-1@example.org",
};

function makeProvider(algorithms?: string[]) {
  const config = {
    get: (k: string, fallback?: unknown) =>
      k === "dex.base_url"
        ? baseUrl
        : k === "dex.client_id"
        ? CLIENT_ID
        : k === "dex.jwt_algorithms"
        ? algorithms ?? fallback
        : undefined,
  };
  const revoked = { isRevoked: async () => false };
  const redis = { getClient: () => ({ set: async () => null }) };
  // deno-lint-ignore no-explicit-any
  return new DexOIDCProvider(config as any, revoked as any, {} as any, redis as any);
}

describe("DexOIDCProvider.verifyToken (JWKS local)", () => {
  before(async () => {
    const jwks = { keys: [] as unknown[] };
    for (const alg of ["RS256", "ES256"] as const) {
      const { publicKey, privateKey } = await generateKeyPair(alg, { extractable: true });
      const kid = `kid-${alg}`;
      keys[alg] = { privateKey, kid };
      jwks.keys.push({ ...(await exportJWK(publicKey)), kid, alg, use: "sig" });
    }
    server = createServer((req, res) => {
      if (req.url === "/keys") {
        res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(jwks));
      } else {
        res.writeHead(404).end("not found");
      }
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  after(async () => {
    await new Promise((resolve) => server.close(resolve));
  });

  for (const alg of ["RS256", "ES256"] as const) {
    it(`accepte un jeton ${alg} valide et en tire les claims (algorithmes configurés)`, async () => {
      const token = await sign(alg, verified);
      assert.deepStrictEqual(await makeProvider(["RS256", "ES256"]).verifyToken(token), {
        operator_id: 1,
        role: "operator.admin",
        token_id: "key-1@example.org",
      });
    });
  }

  async function rejected(token: string, algorithms?: string[]) {
    const err = await assertRejects(() => makeProvider(algorithms).verifyToken(token));
    assertInstanceOf(err, UnauthorizedException);
    assert.deepStrictEqual(err.rpcError?.data, "Jeton invalide");
  }

  it("accepte RS256 par défaut", async () => {
    assert.deepStrictEqual((await makeProvider().verifyToken(await sign("RS256", verified))).operator_id, 1);
  });

  it("rejette par défaut un jeton signé avec un autre algorithme (ES256)", async () => {
    await rejected(await sign("ES256", verified));
  });

  it("rejette un algorithme absent de la liste configurée", async () => {
    await rejected(await sign("RS256", verified), ["ES256"]);
  });

  it("rejette un jeton expiré", async () => {
    const now = Math.floor(Date.now() / 1000);
    await rejected(await sign("RS256", verified, { iat: now - 120, exp: now - 60 }));
  });

  it("rejette un jeton émis il y a plus de maxTokenAge", async () => {
    const now = Math.floor(Date.now() / 1000);
    await rejected(await sign("RS256", verified, { iat: now - 3600, exp: now + 600 }));
  });

  it("rejette une audience erronée", async () => {
    await rejected(await sign("RS256", verified, { aud: "autre" }));
  });

  it("rejette un émetteur erroné", async () => {
    await rejected(await sign("RS256", verified, { iss: "https://autre.example.org" }));
  });

  it("rejette un jeton signé par une clé inconnue", async () => {
    const { privateKey } = await generateKeyPair("RS256");
    const token = await new SignJWT(verified)
      .setProtectedHeader({ alg: "RS256", kid: keys.RS256.kid })
      .setIssuer(baseUrl).setAudience(CLIENT_ID).setIssuedAt().setExpirationTime("5m")
      .sign(privateKey);
    await rejected(token);
  });

  it("expose le claim fautif via JWTClaimValidationFailed", async () => {
    const remote = createRemoteJWKSet(new URL(`${baseUrl}/keys`));
    const token = await sign("RS256", verified, { aud: "autre" });
    const err = await assertRejects(() => jwtVerify(token, remote, { issuer: baseUrl, audience: CLIENT_ID }));
    assertInstanceOf(err, errors.JWTClaimValidationFailed);
    assert.deepStrictEqual(err.claim, "aud");
  });
});
