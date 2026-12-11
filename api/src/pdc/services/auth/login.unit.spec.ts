import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { LOGIN_SESSION_MAX_AGE, loginRoute } from "./login.ts";

const provider = {
  getLoginUrl: () => Promise.resolve({ redirectUrl: "https://idp.test/authorize", state: "s", nonce: "n" }),
};

describe("auth: début de connexion", () => {
  it("ouvre une session courte portant l'état OIDC", async () => {
    const req = { session: { cookie: { maxAge: 24 * 3600 * 1000 } } as Record<string, unknown> };
    let redirected: string | undefined;
    const res = { redirect: (url: string) => (redirected = url) };

    // deno-lint-ignore no-explicit-any
    await loginRoute(provider, false)(req as any, res as any, () => {});

    assertEquals((req.session.cookie as { maxAge: number }).maxAge, LOGIN_SESSION_MAX_AGE);
    const auth = req.session.auth as { state: string; nonce: string };
    assertEquals([auth.state, auth.nonce], ["s", "n"]);
    assertEquals(redirected, "https://idp.test/authorize");
  });

  it("fonctionne sur une session régénérée (vide, sans utilisateur)", async () => {
    const req = { session: { cookie: { maxAge: 24 * 3600 * 1000 } } as Record<string, unknown> };
    const res = { redirect: () => {} };

    // deno-lint-ignore no-explicit-any
    await loginRoute(provider, false)(req as any, res as any, () => {});

    assertEquals(req.session.user, undefined);
    assertEquals((req.session.auth as { state: string }).state, "s");
  });

  it("refuse l'absence de session au lieu de fabriquer un objet simple", async () => {
    const req = {} as Record<string, unknown>;
    let error: unknown;

    // deno-lint-ignore no-explicit-any
    await loginRoute(provider, false)(req as any, { redirect: () => {} } as any, (e: unknown) => (error = e));

    assertEquals(req.session, undefined);
    assertEquals(error instanceof Error, true);
  });
});
