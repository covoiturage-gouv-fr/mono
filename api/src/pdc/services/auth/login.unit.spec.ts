import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { LOGIN_SESSION_MAX_AGE, loginRoute } from "./login.ts";

const provider = {
  getLoginUrl: () =>
    Promise.resolve({
      redirectUrl: new URL("https://idp.test/authorize"),
      state: "s",
      nonce: "n",
      codeVerifier: "v",
    }),
};

describe("auth: début de connexion", () => {
  it("ouvre une session courte portant l'état OIDC", async () => {
    const req = { session: { cookie: { maxAge: 24 * 3600 * 1000 } } as Record<string, unknown> };
    let redirected: string | undefined;
    const res = { redirect: (url: string) => (redirected = url) };

    // deno-lint-ignore no-explicit-any
    await loginRoute(provider, false, "https://app.test")(req as any, res as any, () => {});

    assert.deepStrictEqual((req.session.cookie as { maxAge: number }).maxAge, LOGIN_SESSION_MAX_AGE);
    const auth = req.session.auth as { state: string; nonce: string; codeVerifier: string };
    assert.deepStrictEqual([auth.state, auth.nonce, auth.codeVerifier], ["s", "n", "v"]);
    assert.deepStrictEqual(redirected, "https://idp.test/authorize");
  });

  it("fonctionne sur une session régénérée (vide, sans utilisateur)", async () => {
    const req = { session: { cookie: { maxAge: 24 * 3600 * 1000 } } as Record<string, unknown> };
    const res = { redirect: () => {} };

    // deno-lint-ignore no-explicit-any
    await loginRoute(provider, false, "https://app.test")(req as any, res as any, () => {});

    assert.deepStrictEqual(req.session.user, undefined);
    assert.deepStrictEqual((req.session.auth as { state: string }).state, "s");
  });

  it("refuse l'absence de session au lieu de fabriquer un objet simple", async () => {
    const req = {} as Record<string, unknown>;
    let error: unknown;

    await loginRoute(provider, false, "https://app.test")(
      req as never,
      { redirect: () => {} } as never,
      (e: unknown) => (error = e),
    );

    assert.deepStrictEqual(req.session, undefined);
    assert.deepStrictEqual(error instanceof Error, true);
  });

  it("session déjà connectée : redirige vers le front sans toucher à la session", async () => {
    const auth = { id_token: "tok" };
    const req = { session: { cookie: { maxAge: 1234 }, user: { _id: 1 }, auth } as Record<string, unknown> };
    let redirected: string | undefined;
    const res = { redirect: (url: string) => (redirected = url) };

    // deno-lint-ignore no-explicit-any
    await loginRoute(provider, false, "https://app.test")(req as any, res as any, () => {});

    assert.deepStrictEqual(redirected, "https://app.test");
    assert.equal(req.session.auth, auth);
    assert.deepStrictEqual(req.session.auth, { id_token: "tok" });
    assert.deepStrictEqual((req.session.cookie as { maxAge: number }).maxAge, 1234);
  });
});
