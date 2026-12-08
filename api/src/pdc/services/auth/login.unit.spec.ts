import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { LOGIN_SESSION_MAX_AGE, loginRoute } from "./login.ts";

const provider = {
  getLoginUrl: () => Promise.resolve({ redirectUrl: "https://idp.test/authorize", state: "s", nonce: "n" }),
};

describe("auth: début de connexion", () => {
  it("ouvre une session courte portant l'état OIDC", async () => {
    const req = { session: { cookie: { maxAge: 30 * 86400 * 1000 } } as Record<string, unknown> };
    let redirected: string | undefined;
    const res = { redirect: (url: string) => (redirected = url) };

    // deno-lint-ignore no-explicit-any
    await loginRoute(provider, false)(req as any, res as any, () => {});

    assertEquals((req.session.cookie as { maxAge: number }).maxAge, LOGIN_SESSION_MAX_AGE);
    const auth = req.session.auth as { state: string; nonce: string };
    assertEquals([auth.state, auth.nonce], ["s", "n"]);
    assertEquals(redirected, "https://idp.test/authorize");
  });
});
