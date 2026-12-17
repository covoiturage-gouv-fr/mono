import assert from "node:assert/strict";
import { afterEach, describe, it } from "node:test";
import { ConfigInterfaceResolver } from "#/ilos/common/index.ts";
import { WelcomeUserNotification } from "../notifications/WelcomeUserNotification.ts";
import { BrevoProvider } from "./BrevoProvider.ts";

function fakeConfig(values: Record<string, unknown>): ConfigInterfaceResolver {
  return { get: (k: string, d?: unknown) => values[k] ?? d } as unknown as ConfigInterfaceResolver;
}

function fakeEmailer() {
  const sent: WelcomeUserNotification[] = [];
  // deno-lint-ignore no-explicit-any
  const emailer = { send: async (n: WelcomeUserNotification) => void sent.push(n) } as any;
  return { emailer, sent };
}

const configured = {
  "brevo.apiUrl": "https://brevo.example.com/smtp/email",
  "brevo.apiKey": "secret",
  "brevo.welcomeTemplateId": 12,
};

describe("BrevoProvider.sendWelcomeEmail", () => {
  const originalFetch = globalThis.fetch;
  afterEach(() => {
    globalThis.fetch = originalFetch;
  });

  function stubFetch(status = 200) {
    const calls: { url: string; body: Record<string, unknown> }[] = [];
    globalThis.fetch = ((url: string, init: RequestInit) => {
      calls.push({ url, body: JSON.parse(String(init.body)) });
      return Promise.resolve(new Response("ok", { status }));
    }) as unknown as typeof fetch;
    return calls;
  }

  it("transmet login_url au template Brevo", async () => {
    const calls = stubFetch();
    const provider = new BrevoProvider(fakeConfig(configured), fakeEmailer().emailer);
    await provider.init();

    await provider.sendWelcomeEmail({
      email: "u@example.com",
      siret: "12345678901234",
      login_url: "https://partenaire.example.com",
    });

    assert.deepStrictEqual(calls.length, 1);
    assert.deepStrictEqual(calls[0].url, configured["brevo.apiUrl"]);
    assert.deepStrictEqual(calls[0].body.templateId, 12);
    assert.deepStrictEqual(calls[0].body.params, {
      email: "u@example.com",
      siret: "12345678901234",
      login_url: "https://partenaire.example.com",
    });
  });

  it("n'appelle pas Brevo ni le SMTP quand Brevo est configuré", async () => {
    const calls = stubFetch();
    const { emailer, sent } = fakeEmailer();
    const provider = new BrevoProvider(fakeConfig(configured), emailer);
    await provider.init();

    await provider.sendWelcomeEmail({ email: "u@example.com", siret: "", login_url: "https://x" });

    assert.deepStrictEqual(calls.length, 1);
    assert.deepStrictEqual(sent.length, 0);
  });

  it("envoie l'e-mail de bienvenue par SMTP quand Brevo n'est pas configuré", async () => {
    const calls = stubFetch();
    const { emailer, sent } = fakeEmailer();
    const provider = new BrevoProvider(fakeConfig({ ...configured, "brevo.apiKey": "" }), emailer);
    await provider.init();

    await provider.sendWelcomeEmail({ email: "u@example.com", siret: "12345678901234", login_url: "https://x" });

    assert.deepStrictEqual(calls.length, 0);
    assert.deepStrictEqual(sent.length, 1);
    assert.deepStrictEqual(sent[0].to, "u@example.com");
    assert.deepStrictEqual((sent[0].data as { siret?: string }).siret, "12345678901234");
    assert.deepStrictEqual(sent[0].data.action_href, "https://x");
  });
});
