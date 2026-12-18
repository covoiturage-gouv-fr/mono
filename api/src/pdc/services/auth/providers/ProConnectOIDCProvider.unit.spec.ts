import { ConfigInterfaceResolver, ServiceUnavailableException } from "#/ilos/common/index.ts";
import { type ProConnectLink, UserRepository } from "#/pdc/services/auth/providers/UserRepository.ts";
import assert from "node:assert/strict";
import { describe, it, mock } from "node:test";
import { logger } from "#/lib/logger/index.ts";
import { assertRejects } from "#/lib/test/assert.ts";
import { getPermissions } from "../config/permissions.ts";
import { ConfigStore } from "#/ilos/core/extensions/Config.ts";
import { errorCode } from "./proconnectLog.ts";
import {
  failsMfaCheck,
  failsSirenCheck,
  MFA_ACR_VALUES,
  mfaClaimsParameter,
  MfaRequiredError,
  PROCONNECT_SCOPE,
  ProConnectOIDCProvider,
  sirenRefusal,
} from "./ProConnectOIDCProvider.ts";

describe("ProConnectOIDCProvider.failsSirenCheck", () => {
  it("fails closed when login_siren is null and user is not registry.admin", () => {
    assert.deepStrictEqual(
      failsSirenCheck({ siren: "123456789" }, { login_siren: null, role: "territory.admin" }),
      true,
    );
  });

  it("fails closed when login_siren is empty and user is not registry.admin", () => {
    assert.deepStrictEqual(failsSirenCheck({ siren: "123456789" }, { login_siren: "", role: "territory.admin" }), true);
  });

  it("passes for registry.admin regardless of siren", () => {
    assert.deepStrictEqual(
      failsSirenCheck({ siren: "999999999" }, { login_siren: null, role: "registry.admin" }),
      false,
    );
  });

  it("passes when proconnect siren matches login_siren", () => {
    assert.deepStrictEqual(
      failsSirenCheck({ siren: "123456789" }, { login_siren: "123456789", role: "territory.admin" }),
      false,
    );
  });

  it("fails when proconnect siren differs from login_siren", () => {
    assert.deepStrictEqual(
      failsSirenCheck({ siren: "123456789" }, { login_siren: "987654321", role: "territory.admin" }),
      true,
    );
  });
});

describe("ProConnectOIDCProvider.sirenRefusal", () => {
  it("compare le SIREN ProConnect aux 9 premiers chiffres de login_siret", () => {
    const user = { login_siret: "12345678900012", login_siren: null, role: "territory.admin" };
    assert.deepStrictEqual(sirenRefusal({ siren: "123456789" }, user), null);
    assert.deepStrictEqual(sirenRefusal({ siren: "987654321" }, user), "siren_mismatch");
  });

  it("login_siret prime sur login_siren", () => {
    const user = { login_siret: "12345678900012", login_siren: "987654321", role: "territory.admin" };
    assert.deepStrictEqual(sirenRefusal({ siren: "123456789" }, user), null);
    assert.deepStrictEqual(sirenRefusal({ siren: "987654321" }, user), "siren_mismatch");
  });

  it("repli sur login_siren quand login_siret est absent ou vide", () => {
    for (const login_siret of [null, undefined, "", "  "]) {
      const user = { login_siret, login_siren: "123456789", role: "territory.admin" };
      assert.deepStrictEqual(sirenRefusal({ siren: "123456789" }, user), null);
    }
  });

  it("no_login_siren quand ni login_siret ni login_siren", () => {
    assert.deepStrictEqual(
      sirenRefusal({ siren: "123456789" }, { login_siret: null, login_siren: null, role: "territory.admin" }),
      "no_login_siren",
    );
  });

  it("renvoie null pour registry.admin", () => {
    assert.deepStrictEqual(sirenRefusal({ siren: "999999999" }, { login_siren: null, role: "registry.admin" }), null);
  });

  it("renvoie no_login_siren quand login_siren est null, vide ou blanc", () => {
    for (const login_siren of [null, undefined, "", "  "]) {
      assert.deepStrictEqual(
        sirenRefusal({ siren: "123456789" }, { login_siren, role: "territory.admin" }),
        "no_login_siren",
      );
    }
  });

  it("renvoie siren_mismatch quand le SIREN diffère", () => {
    assert.deepStrictEqual(
      sirenRefusal({ siren: "123456789" }, { login_siren: "987654321", role: "territory.admin" }),
      "siren_mismatch",
    );
  });

  it("renvoie null quand le SIREN correspond", () => {
    assert.deepStrictEqual(
      sirenRefusal({ siren: "123456789" }, { login_siren: "123456789", role: "territory.admin" }),
      null,
    );
  });
});

describe("ProConnectOIDCProvider MFA", () => {
  it("builds the claims parameter requesting an essential MFA acr", () => {
    assert.deepStrictEqual(
      mfaClaimsParameter(["eidas1-mfa", "eidas2"]),
      '{"id_token":{"acr":{"essential":true,"values":["eidas1-mfa","eidas2"]}}}',
    );
  });

  it("accepts an acr listed in the MFA values", () => {
    assert.deepStrictEqual(failsMfaCheck("eidas1-mfa", MFA_ACR_VALUES), false);
  });

  it("rejects an acr without MFA", () => {
    assert.deepStrictEqual(failsMfaCheck("eidas1", MFA_ACR_VALUES), true);
  });

  it("fails closed when the acr claim is missing", () => {
    assert.deepStrictEqual(failsMfaCheck(undefined, MFA_ACR_VALUES), true);
  });

  it("fails closed when the acr claim is not a string", () => {
    assert.deepStrictEqual(failsMfaCheck(["eidas1-mfa"], MFA_ACR_VALUES), true);
  });

  it("covers every acr level documented as MFA-capable", () => {
    assert.deepStrictEqual(MFA_ACR_VALUES, ["eidas0-mfa", "eidas1-mfa", "eidas2", "eidas3"]);
  });
});

describe("MfaRequiredError", () => {
  it("exposes the refused acr", () => {
    assert.deepStrictEqual(new MfaRequiredError("x", "eidas1").acr, "eidas1");
  });
});

// Découverte OIDC : le démarrage ne doit pas dépendre de la disponibilité de ProConnect.
class DiscoveryProvider extends ProConnectOIDCProvider {
  private readonly unreachable: boolean;
  public calls = 0;

  constructor(config: ConfigInterfaceResolver, unreachable: boolean) {
    super(config, {} as UserRepository);
    this.unreachable = unreachable;
  }

  protected override getConfig(): Promise<void> {
    this.calls++;
    return this.unreachable ? Promise.reject(new Error("connect ECONNREFUSED")) : Promise.resolve();
  }
}

function makeConfig(enabled: boolean): ConfigInterfaceResolver {
  const values: Record<string, unknown> = {
    "proconnect.enabled": enabled,
    "proconnect.require_mfa": true,
    "proconnect.redirect_url": "http://localhost:8080/auth/login/callback",
  };
  return { get: (k: string) => values[k] } as unknown as ConfigInterfaceResolver;
}

describe("ProConnectOIDCProvider discovery", () => {
  it("démarre malgré un fournisseur injoignable", async () => {
    const provider = new DiscoveryProvider(makeConfig(true), true);
    await provider.init();
    assert.deepStrictEqual(provider.calls, 1);
  });

  it("tente la découverte au démarrage quand le fournisseur répond", async () => {
    const provider = new DiscoveryProvider(makeConfig(true), false);
    await provider.init();
    assert.deepStrictEqual(provider.calls, 1);
  });

  it("ne tente rien quand ProConnect est désactivé", async () => {
    const provider = new DiscoveryProvider(makeConfig(false), true);
    await provider.init();
    assert.deepStrictEqual(provider.calls, 0);
  });

  // Hors démarrage l'échec reste bloquant : pas de connexion sur un client non configuré.
  it("remonte l'échec de découverte à la connexion", async () => {
    const provider = new DiscoveryProvider(makeConfig(true), true);
    await assertRejects(() => provider.getLoginUrl(), Error, "ECONNREFUSED");
  });
});

// getLocalUser est protected : exposé par sous-classe.
class LocalUserProvider extends ProConnectOIDCProvider {
  public links: Array<{ userId: number; sub: string; issuer?: string }> = [];

  constructor(authenticateByEmail: () => Promise<unknown>, link: ProConnectLink = "match") {
    const linkProConnect = (userId: number, sub: string, issuer?: string) => {
      this.links.push({ userId, sub, issuer });
      return Promise.resolve(link);
    };
    super(makeConfig(true), { authenticateByEmail, linkProConnect } as unknown as UserRepository);
  }

  lookup(email: string, siret: string, given_name?: string, family_name?: string) {
    return this.getLocalUser(email, siret, { sub: "sub-1", issuer: "idp-1" }, given_name, family_name);
  }
}

describe("ProConnectOIDCProvider.getLocalUser", () => {
  const email = "jean.dupont@idfm.fr";
  const base = {
    _id: 1,
    email,
    role: "territory.admin",
    login_siren: "123456789",
    scopes: [{ territory_id: 1, label: "IDFM" }],
  };

  it("not_found quand l'utilisateur n'existe pas", async () => {
    const res = await new LocalUserProvider(() => Promise.resolve(null)).lookup(email, "12345678900012");
    assert.deepStrictEqual(res, { user: null, reason: "not_found" });
  });

  it("anonymous_role quand le compte porte le rôle anonymous", async () => {
    const provider = new LocalUserProvider(() => Promise.resolve({ ...base, role: "anonymous" }));
    assert.deepStrictEqual(await provider.lookup(email, "12345678900012"), { user: null, reason: "anonymous_role" });
  });

  it("no_login_siren quand l'utilisateur n'a pas de SIREN de connexion", async () => {
    const provider = new LocalUserProvider(() => Promise.resolve({ ...base, login_siren: null }));
    assert.deepStrictEqual(await provider.lookup(email, "12345678900012"), { user: null, reason: "no_login_siren" });
  });

  it("no_scope quand aucun rattachement valide ne subsiste", async () => {
    const provider = new LocalUserProvider(() => Promise.resolve({ ...base, scopes: [] }));
    assert.deepStrictEqual(await provider.lookup(email, "12345678900012"), { user: null, reason: "no_scope" });
  });

  it("registry.admin se connecte sans rattachement", async () => {
    const provider = new LocalUserProvider(() => Promise.resolve({ ...base, role: "registry.admin", scopes: [] }));
    assert.deepStrictEqual((await provider.lookup(email, "98765432100012")).user?._id, 1);
  });

  it("siren_mismatch quand le SIRET ne correspond pas", async () => {
    const provider = new LocalUserProvider(() => Promise.resolve(base));
    assert.deepStrictEqual(await provider.lookup(email, "98765432100012"), { user: null, reason: "siren_mismatch" });
  });

  it("db_error avec un code sans donnée personnelle", async () => {
    const provider = new LocalUserProvider(() => Promise.reject(new TypeError(`boom ${email}`)));
    const res = await provider.lookup(email, "12345678900012");
    assert.deepStrictEqual(res.user, null);
    if (res.user !== null) return;
    assert.deepStrictEqual(res.reason, "db_error");
    assert.deepStrictEqual(res.error, errorCode(new TypeError("x")));
    assert.deepStrictEqual(res.error?.includes(email), false);
    assert.deepStrictEqual(res.error?.includes("@"), false);
  });

  it("renvoie l'utilisateur enrichi du nom et des permissions", async () => {
    const provider = new LocalUserProvider(() => Promise.resolve(base));
    const res = await provider.lookup(email, "12345678900012", "Jean", "Dupont");
    if (res.user === null) throw new Error("user attendu");
    assert.deepStrictEqual(res.user.name, "Jean Dupont");
    assert.deepStrictEqual(res.user.role, "territory.admin");
    assert.deepStrictEqual(res.user.permissions, getPermissions("territory.admin"));
  });
});

describe("ProConnectOIDCProvider lien au sub ProConnect", () => {
  const email = "jean.dupont@idfm.fr";
  const base = {
    _id: 7,
    email,
    role: "registry.admin",
    login_siren: null,
    scopes: [],
  };

  function captureLogs() {
    const lines: string[] = [];
    const record = (msg: unknown) => {
      lines.push(String(msg));
      return msg;
    };
    mock.method(logger, "info", record);
    mock.method(logger, "warn", record);
    return lines;
  }

  it("premier login : enregistre le sub et l'émetteur", async () => {
    const provider = new LocalUserProvider(() => Promise.resolve(base), "linked");
    const res = await provider.lookup(email, "12345678900012");
    assert.deepStrictEqual(res.user?._id, 7);
    assert.deepStrictEqual(provider.links, [{ userId: 7, sub: "sub-1", issuer: "idp-1" }]);
  });

  it("sub déjà enregistré et identique : connexion acceptée", async () => {
    const provider = new LocalUserProvider(() => Promise.resolve(base), "match");
    assert.deepStrictEqual((await provider.lookup(email, "12345678900012")).user?._id, 7);
  });

  it("sub enregistré différent : refus et log d'audit sans donnée personnelle", async (t) => {
    t.after(() => mock.restoreAll());
    const lines = captureLogs();
    const provider = new LocalUserProvider(() => Promise.resolve(base), "mismatch");
    assert.deepStrictEqual(await provider.lookup(email, "12345678900012"), { user: null, reason: "sub_mismatch" });
    const audit = lines.find((l) => l.startsWith("[audit] auth:proconnect_sub_mismatch"));
    assert.ok(audit, lines.join("\n"));
    assert.match(audit, /user_id=7/);
    assert.doesNotMatch(audit, /@|sub-1/);
  });

  it("sub lié à un autre compte : refus", async () => {
    const provider = new LocalUserProvider(() => Promise.resolve(base), "taken");
    assert.deepStrictEqual(await provider.lookup(email, "12345678900012"), { user: null, reason: "sub_taken" });
  });

  it("ne lie rien quand un autre contrôle refuse", async () => {
    const provider = new LocalUserProvider(
      () => Promise.resolve({ ...base, role: "territory.admin", login_siren: "987654321" }),
      "linked",
    );
    assert.deepStrictEqual((await provider.lookup(email, "12345678900012")).user, null);
    assert.deepStrictEqual(provider.links, []);
  });
});

describe("ProConnectOIDCProvider scope", () => {
  it("demande idp_id pour tracer le fournisseur d'identité", () => {
    assert.deepStrictEqual(PROCONNECT_SCOPE.split(" ").includes("idp_id"), true);
  });
});

describe("ProConnectOIDCProvider non configuré (shadow)", () => {
  const provider = (proconnect: Record<string, unknown>) =>
    new ProConnectOIDCProvider(new ConfigStore({ proconnect }), {} as UserRepository);

  it("connexion : 503", async () => {
    const p = provider({ enabled: false, require_mfa: true, base_url: undefined });
    await p.init();
    await assertRejects(() => p.getLoginUrl(), ServiceUnavailableException);
  });

  it("désactivé explicitement mais configuré : erreur inchangée", async () => {
    const p = provider({
      enabled: false,
      require_mfa: true,
      base_url: new URL("https://idp.example"),
    });
    await assertRejects(() => p.getLoginUrl(), Error, "disabled");
  });
});
