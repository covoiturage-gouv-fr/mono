import { assert, assertEquals, assertRejects } from "dep:assert";
import { createLocalJWKSet, exportPKCS8, generateKeyPair, jwtVerify } from "dep:jose";
import { describe, it } from "dep:testing-bdd";

import { DatalakeTokenSigner, jwksRoute, tokenRoute } from "./datalakeToken.ts";

const ISSUER = "https://api.example";

async function pem() {
  const { privateKey } = await generateKeyPair("RS256", { extractable: true, modulusLength: 2048 });
  return exportPKCS8(privateKey);
}

function mockRes() {
  return {
    statusCode: 200,
    body: undefined as unknown,
    headers: {} as Record<string, string>,
    status(code: number) {
      this.statusCode = code;
      return this;
    },
    json(payload: unknown) {
      this.body = payload;
      return this;
    },
    set(name: string, value: string) {
      this.headers[name] = value;
      return this;
    },
  };
}

// Comptes connus en base, avec leur rôle courant.
class StubUserRepository {
  constructor(private known: Record<number, string> | number[]) {}
  findById(id: number) {
    const roles = Array.isArray(this.known)
      ? Object.fromEntries(this.known.map((k) => [k, "registry.admin"]))
      : this.known;
    return Promise.resolve(id in roles ? { _id: id, role: roles[id] } : null);
  }
}

// Périmètres rattachés en base : "user:territory" ou "user:op:operator".
class StubScopeRepository {
  constructor(private scopes: string[] = []) {}
  userHasTerritory(userId: number, territoryId: number) {
    return Promise.resolve(this.scopes.includes(`${userId}:${territoryId}`));
  }
  userHasOperator(userId: number, operatorId: number) {
    return Promise.resolve(this.scopes.includes(`${userId}:op:${operatorId}`));
  }
}

const route = (
  signer: DatalakeTokenSigner | undefined,
  users: Record<number, string> | number[],
  scopes: string[] = [],
) => tokenRoute(signer, new StubUserRepository(users) as never, new StubScopeRepository(scopes) as never);

// deno-lint-ignore no-explicit-any
async function call(handler: any, req: any) {
  const res = mockRes();
  let nextErr: unknown;
  await handler(req, res, (err: unknown) => (nextErr = err));
  if (nextErr) throw nextErr;
  return res;
}

describe("DatalakeTokenSigner", () => {
  it("signe un jeton RS256 vérifiable par le JWKS publié", async () => {
    const signer = await DatalakeTokenSigner.fromPem(await pem(), ISSUER);
    const token = await signer.sign({ _id: 42, role: "territory.user", operator_id: null, territory_id: 7 });

    const { payload, protectedHeader } = await jwtVerify(token, createLocalJWKSet(signer.jwks()), {
      issuer: ISSUER,
      audience: "api-datalake",
    });
    assertEquals(protectedHeader.alg, "RS256");
    assertEquals(payload.sub, "42");
    assertEquals(payload.name, "territory.user:0");
    assertEquals(payload.territory_id, 7);
    assertEquals(payload.exp! - payload.iat!, 600);
  });

  it("porte l'opérateur dans name et aucun territoire", async () => {
    const signer = await DatalakeTokenSigner.fromPem(await pem(), ISSUER);
    const token = await signer.sign({ _id: 1, role: "operator.admin", operator_id: 12, territory_id: null });
    const { payload } = await jwtVerify(token, createLocalJWKSet(signer.jwks()));
    assertEquals(payload.name, "operator.admin:12");
    assertEquals(payload.territory_id, null);
  });

  it("ne publie que la partie publique de la clé", async () => {
    const signer = await DatalakeTokenSigner.fromPem(await pem(), ISSUER);
    const [key] = signer.jwks().keys;
    assertEquals(Object.keys(key).sort(), ["alg", "e", "kid", "kty", "n", "use"]);
  });

  it("refuse une clé invalide", async () => {
    await assertRejects(() => DatalakeTokenSigner.fromPem("pas une clé", ISSUER));
  });
});

describe("GET /auth/token (tokenRoute)", () => {
  it("401 sans session", async () => {
    const signer = await DatalakeTokenSigner.fromPem(await pem(), ISSUER);
    const res = await call(route(signer, []), { session: {} });
    assertEquals(res.statusCode, 401);
  });

  it("401 si le compte a été supprimé", async () => {
    const signer = await DatalakeTokenSigner.fromPem(await pem(), ISSUER);
    const user = { _id: 5, role: "registry.admin", operator_id: null, territory_id: null };
    const res = await call(route(signer, []), { session: { user } });
    assertEquals(res.statusCode, 401);
  });

  it("503 sans clé de signature configurée", async () => {
    const res = await call(route(undefined, [5]), {
      session: { user: { _id: 5, role: "registry.admin" } },
    });
    assertEquals(res.statusCode, 503);
  });

  it("émet un jeton pour le contexte actif de la session", async () => {
    const signer = await DatalakeTokenSigner.fromPem(await pem(), ISSUER);
    const user = { _id: 5, role: "territory.admin", operator_id: null, territory_id: 9 };
    const res = await call(route(signer, { 5: "territory.admin" }, ["5:9"]), { session: { user } });
    assertEquals(res.statusCode, 200);
    assertEquals(res.headers["Cache-Control"], "no-store");
    const body = res.body as { token: string; expires_in: number };
    assertEquals(body.expires_in, 600);
    const { payload } = await jwtVerify(body.token, createLocalJWKSet(signer.jwks()));
    assertEquals(payload.territory_id, 9);
  });
});

describe("GET /auth/token : session confrontée à la base", () => {
  it("signe avec le rôle relu en base, pas celui de la session", async () => {
    const signer = await DatalakeTokenSigner.fromPem(await pem(), ISSUER);
    const user = { _id: 5, role: "territory.admin", operator_id: null, territory_id: 9 };
    const res = await call(route(signer, { 5: "territory.user" }, ["5:9"]), { session: { user } });
    const { payload } = await jwtVerify((res.body as { token: string }).token, createLocalJWKSet(signer.jwks()));
    assertEquals(payload.name, "territory.user:0");
  });

  it("403 si le territoire actif n'est plus rattaché au compte", async () => {
    const signer = await DatalakeTokenSigner.fromPem(await pem(), ISSUER);
    const user = { _id: 5, role: "territory.admin", operator_id: null, territory_id: 9 };
    const res = await call(route(signer, { 5: "territory.admin" }, ["5:8"]), { session: { user } });
    assertEquals(res.statusCode, 403);
  });

  it("403 si l'opérateur n'est plus rattaché au compte", async () => {
    const signer = await DatalakeTokenSigner.fromPem(await pem(), ISSUER);
    const user = { _id: 6, role: "operator.admin", operator_id: 12, territory_id: null };
    const ok = await call(route(signer, { 6: "operator.admin" }, ["6:op:12"]), { session: { user } });
    assertEquals(ok.statusCode, 200);
    const ko = await call(route(signer, { 6: "operator.admin" }, []), { session: { user } });
    assertEquals(ko.statusCode, 403);
  });
});

describe("GET /.well-known/jwks.json (jwksRoute)", () => {
  it("sert le JWKS, vide sans clé", async () => {
    const signer = await DatalakeTokenSigner.fromPem(await pem(), ISSUER);
    const res = await call(jwksRoute(signer), {});
    assertEquals((res.body as { keys: unknown[] }).keys.length, 1);
    const empty = await call(jwksRoute(undefined), {});
    assert(Array.isArray((empty.body as { keys: unknown[] }).keys));
    assertEquals((empty.body as { keys: unknown[] }).keys.length, 0);
  });
});
