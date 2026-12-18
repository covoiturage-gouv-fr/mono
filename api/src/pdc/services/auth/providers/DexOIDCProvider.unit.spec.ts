import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertInstanceOf, assertRejects, assertThrows } from "#/lib/test/assert.ts";
import { ConfigStore } from "#/ilos/core/extensions/Config.ts";
import { setEnv } from "#/lib/env/index.ts";
import { ServiceUnavailableException, UnauthorizedException } from "#/ilos/common/index.ts";
import { errors } from "jose";
import { DexOIDCProvider, parseTokenSubject, toVerificationError } from "./DexOIDCProvider.ts";

const {
  JWKSNoMatchingKey,
  JWKSTimeout,
  JWSSignatureVerificationFailed,
  JWTClaimValidationFailed,
  JWTExpired,
  JWTInvalid,
} = errors;

describe("DexOIDCProvider.toVerificationError", () => {
  // Any token the client sends that we cannot positively verify is an auth
  // problem (401), never a server error (500).
  const tokenFailures = {
    "an expired token": new JWTExpired("token expired", {}),
    "a malformed token": new JWTInvalid("invalid"),
    "a bad signature": new JWSSignatureVerificationFailed(),
    "a failed claim (issuer/audience)": new JWTClaimValidationFailed("bad iss", {}),
    "an unknown signing key": new JWKSNoMatchingKey(),
  };

  for (const [label, error] of Object.entries(tokenFailures)) {
    it(`maps ${label} to a 401 UnauthorizedException`, () => {
      const out = toVerificationError(error);
      assertInstanceOf(out, UnauthorizedException);
      assert.deepStrictEqual(out.httpCode, 401);
    });
  }

  it("ne relaie pas le message de la bibliothèque de vérification", () => {
    const out = toVerificationError(new JWTClaimValidationFailed('unexpected "iss" claim value', {}));
    assertInstanceOf(out, UnauthorizedException);
    assert.deepStrictEqual(out.rpcError?.data, "Jeton invalide");
  });

  it("maps a JWKS timeout to a 503 ServiceUnavailableException (our auth backend is down)", () => {
    const out = toVerificationError(new JWKSTimeout());
    assertInstanceOf(out, ServiceUnavailableException);
    assert.deepStrictEqual(out.httpCode, 503);
  });

  it("rethrows non-jose errors untouched", () => {
    const original = new TypeError("fetch failed");
    assert.strictEqual(toVerificationError(original), original);
  });
});

describe("DexOIDCProvider.parseTokenSubject", () => {
  it("parses a well-formed operator subject", () => {
    assert.deepStrictEqual(parseTokenSubject("operator.admin:1"), { role: "operator.admin", operator_id: 1 });
  });

  it("parses the legacy application role", () => {
    assert.deepStrictEqual(parseTokenSubject("application:42"), { role: "application", operator_id: 42 });
  });

  it("accepts operator_id 0 (e.g. registry.admin:0)", () => {
    assert.deepStrictEqual(parseTokenSubject("registry.admin:0"), { role: "registry.admin", operator_id: 0 });
  });

  const malformed = {
    "undefined": undefined,
    "empty": "",
    "missing operator_id": "operator.admin",
    "trailing colon / empty operator_id": "operator.admin:",
    "non-numeric operator_id": "operator.admin:abc",
    "leading colon / empty role": ":1",
    "extra segments": "operator.admin:1:2",
    "operator_id beyond the safe integer range": "operator.admin:99999999999999999999",
    "non-string": 1,
    "array": ["operator.admin:1"],
  };

  for (const [label, name] of Object.entries(malformed)) {
    it(`rejects a ${label} subject with 401`, () => {
      assertThrows(() => parseTokenSubject(name), UnauthorizedException);
    });
  }
});

describe("DexOIDCProvider.recordUse", () => {
  class Exposed extends DexOIDCProvider {
    use(tokenId: string, operatorId: number) {
      this.recordUse(tokenId, operatorId);
    }
  }

  function setup(set: () => Promise<string | null>, touch = async () => {}) {
    const touched: string[] = [];
    const redis = { getClient: () => ({ set }) };
    const credentials = {
      touch: async (id: string, op: number) => {
        await touch();
        touched.push(`${id}:${op}`);
      },
    };
    // deno-lint-ignore no-explicit-any
    const provider = new Exposed({} as any, {} as any, credentials as any, redis as any);
    return { provider, touched };
  }
  const flush = () => new Promise((r) => setTimeout(r, 0));

  it("touches the key when the hourly mark is newly set", async () => {
    const { provider, touched } = setup(async () => "OK");
    provider.use("key-1", 7);
    await flush();
    assert.deepStrictEqual(touched, ["key-1:7"]);
  });

  it("does not touch the key when already marked this hour", async () => {
    const { provider, touched } = setup(async () => null);
    provider.use("key-1", 7);
    await flush();
    assert.deepStrictEqual(touched, []);
  });

  it("never throws when Redis or Postgres fail", async () => {
    setup(async () => {
      throw new Error("redis down");
    }).provider.use("key-1", 7);
    setup(async () => "OK", async () => {
      throw new Error("pg down");
    }).provider.use("key-1", 7);
    await flush();
  });
});

describe("DexOIDCProvider sans Dex (shadow)", () => {
  const config = new ConfigStore({ dex: { base_url: "", client_id: "", client_secret: "" } });
  // deno-lint-ignore no-explicit-any
  const provider = () => new DexOIDCProvider(config, {} as any, {} as any, {} as any);

  it("init passe, la vérification répond 503", async () => {
    setEnv("APP_ENV", "shadow");
    try {
      const p = provider();
      await p.init();
      await assertRejects(() => p.verifyToken("x.y.z"), ServiceUnavailableException);
    } finally {
      setEnv("APP_ENV");
    }
  });

  it("DEX_BASE_URL vide hors shadow : échec au démarrage", async () => {
    await assertRejects(() => provider().init(), ServiceUnavailableException);
  });

  it("l'obtention de jeton répond 503", async () => {
    await assertRejects(() => provider().getToken("a", "b"), ServiceUnavailableException);
  });
});
