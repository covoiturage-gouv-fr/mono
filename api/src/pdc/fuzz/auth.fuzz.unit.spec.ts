import "./env.ts";
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { createLocalJWKSet, exportJWK, generateKeyPair, SignJWT } from "jose";
import express, { type NextFunction, type Request, type Response } from "express";
import type { AddressInfo } from "node:net";
import { type KernelInterface, UnauthorizedException } from "#/ilos/common/index.ts";
import { fuzzRuns, fuzzSeed, leaksInternals, NASTY_STRINGS, randomString, Rng } from "#/lib/test/fuzz.ts";
import { authGuard } from "#/pdc/proxy/middlewares/authGuard.ts";
import { cacheMiddleware } from "#/pdc/proxy/middlewares/cacheMiddleware.ts";
import { errorHandlerMiddleware } from "#/pdc/proxy/middlewares/errorHandlerMiddleware.ts";
import { DexOIDCProvider } from "#/pdc/services/auth/providers/DexOIDCProvider.ts";

const RUNS = fuzzRuns(500);
const MAX_MS = 200;
const ISSUER = "http://dex.example.test";
const CLIENT_ID = "rpc-client";

const { publicKey, privateKey } = await generateKeyPair("RS256", { extractable: true });
const jwks = createLocalJWKSet({ keys: [{ ...(await exportJWK(publicKey)), kid: "k1", alg: "RS256", use: "sig" }] });

// JWKS local : la vérification réelle (jose) s'exécute sans réseau.
class LocalDex extends DexOIDCProvider {
  protected override getJWKS() {
    return jwks as never;
  }
}
const config = {
  get: (k: string, fallback?: unknown) => ({ "dex.base_url": ISSUER, "dex.client_id": CLIENT_ID })[k] ?? fallback,
};
const dex = new LocalDex(
  config as never,
  { isRevoked: async () => false } as never,
  { touch: async () => undefined } as never,
  { getClient: () => ({ set: async () => null }) } as never,
);

async function sign(claims: Record<string, unknown>, header: Record<string, unknown> = {}) {
  return await new SignJWT(claims)
    .setProtectedHeader({ alg: "RS256", kid: "k1", ...header })
    .setIssuer(ISSUER).setAudience(CLIENT_ID).setIssuedAt().setExpirationTime("5m")
    .sign(privateKey);
}

const b64 = (v: unknown) => Buffer.from(typeof v === "string" ? v : JSON.stringify(v)).toString("base64url");

async function tokenFor(rng: Rng, valid: string): Promise<string> {
  const [h, p, s] = valid.split(".");
  switch (rng.int(0, 9)) {
    case 0:
      return rng.pick(NASTY_STRINGS);
    case 1:
      return randomString(rng, rng.int(0, 600));
    case 2:
      return `${b64({ alg: "none" })}.${p}.`;
    case 3:
      return `${b64({ alg: rng.pick(["HS256", "RS512", "ES256", "PS256", ""]), kid: "k1" })}.${p}.${s}`;
    case 4:
      return `${h}.${b64({ name: "operator.admin:1", email: "x@y.z", iss: ISSUER, aud: CLIENT_ID })}.${s}`;
    case 5:
      return `${h}.${p}.${s.slice(0, -2)}${rng.pick(["AA", "__", "-"])}`;
    case 6:
      return await sign({
        name: rng.pick([
          "operator.admin:abc",
          "operator.admin:1:2",
          ":1",
          "operator.admin:-1",
          "operator.admin:99999999999999999999",
          1,
          null,
        ]),
        email: "k@x.y",
      });
    case 7:
      return await sign({
        name: "operator.admin:1",
        email: rng.pick([["a"], "", 1, null, { a: 1 }, "x".repeat(10_000)]),
      });
    case 8:
      return [h, p, s, "x"].slice(0, rng.int(1, 4)).join(".") + rng.pick(["", ".", "..", " "]);
    default:
      return `${
        b64({
          alg: "RS256",
          kid: rng.pick(["k2", "", "../k1", "x".repeat(1_000)]),
          crit: rng.bool() ? ["b64"] : undefined,
        })
      }.${p}.${s}`;
  }
}

describe("fuzz de l'authentification par jeton", () => {
  it("verifyToken : utilisateur ou UnauthorizedException, sans détail interne", async () => {
    const rng = new Rng(fuzzSeed());
    const valid = await sign({ name: "operator.admin:1", email: "key@example.org" });
    assert.deepStrictEqual((await dex.verifyToken(valid)).operator_id, 1);
    for (let i = 0; i < RUNS; i++) {
      const token = await tokenFor(rng, valid);
      const start = performance.now();
      const outcome: Awaited<ReturnType<typeof dex.verifyToken>> | Error = await dex.verifyToken(token).catch((
        e: Error,
      ) => e);
      const ms = performance.now() - start;
      const repro = JSON.stringify(token).slice(0, 200);
      assert(ms < MAX_MS, `${Math.round(ms)} ms ← ${repro}`);
      if (outcome instanceof Error) {
        assert(outcome instanceof UnauthorizedException, `${outcome.constructor.name} ${outcome.message} ← ${repro}`);
        assert(!leaksInternals(outcome.message), `${outcome.message} ← ${repro}`);
      } else {
        assert(
          Number.isSafeInteger(outcome.operator_id) && outcome.operator_id >= 0,
          `${JSON.stringify(outcome)} ← ${repro}`,
        );
      }
    }
  });

  it("en-têtes Authorization et X-Route-Cache-Auth : 401/403 sans 5xx", async () => {
    const kernel = { get: () => dex } as unknown as KernelInterface;
    const cache = cacheMiddleware({ enabled: false, authToken: "s3cr3t-token" });
    const app = express();
    app.get(
      "/private",
      authGuard(kernel),
      (req: Request, res: Response) => res.status(req.stateless?.user ? 200 : 401).end(),
    );
    app.delete("/cache", cache.auth(), (_req: Request, res: Response) => res.status(200).end());
    app.use((err: Error, req: Request, res: Response, next: NextFunction) =>
      errorHandlerMiddleware(err, req, res, next)
    );
    const server = app.listen(0);
    await new Promise((resolve) => server.once("listening", resolve));
    const { port } = server.address() as AddressInfo;
    const rng = new Rng(fuzzSeed());
    const valid = await sign({ name: "operator.admin:1", email: "key@example.org" });
    try {
      for (let i = 0; i < RUNS; i++) {
        // Les en-têtes HTTP n'admettent que du latin-1 imprimable.
        const raw = (await tokenFor(rng, valid)).replace(/[^\x20-\x7e]/g, "").slice(0, 8_000);
        const auth = rng.pick([
          `Bearer ${raw}`,
          `bearer\t${raw}`,
          raw,
          `Basic ${raw}`,
          `Bearer ${" ".repeat(4_000)}x`,
          "Bearer",
        ]);
        const [a, b] = await Promise.all([
          fetch(`http://127.0.0.1:${port}/private`, { headers: { Authorization: auth } }),
          fetch(`http://127.0.0.1:${port}/cache`, { method: "DELETE", headers: { "X-Route-Cache-Auth": raw || "x" } }),
        ]);
        const texts = [await a.text(), await b.text()];
        assert([200, 401].includes(a.status), `${a.status} ${texts[0]} ← ${auth.slice(0, 120)}`);
        assert([200, 403].includes(b.status), `${b.status} ← ${raw.slice(0, 120)}`);
        assert.notStrictEqual(b.status, 200, `cache vidé avec ${raw.slice(0, 40)}`);
        for (const t of texts) assert(!leaksInternals(t), t);
      }
    } finally {
      await new Promise((resolve) => server.close(resolve));
    }
  });
});
