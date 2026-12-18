import assert from "node:assert/strict";
import { afterEach, describe, it } from "node:test";
import { ConfigInterfaceResolver } from "#/ilos/common/index.ts";
import { BrevoMailer } from "./BrevoMailer.ts";
import { setEnv } from "#/lib/env/index.ts";
import process from "node:process";

const configured = {
  "notification.brevo.apiUrl": "https://brevo.example.com/smtp/email",
  "notification.brevo.apiKey": "secret-key",
  "notification.brevo.templates": { welcome: 12, exportError: 0 },
};

async function mailer(values: Record<string, unknown>) {
  const config = { get: (k: string, d?: unknown) => values[k] ?? d } as unknown as ConfigInterfaceResolver;
  const m = new BrevoMailer(config);
  await m.init();
  return m;
}

const message = {
  template: "welcome" as const,
  to: { email: "u@example.com", name: "U" },
  params: { email: "u@example.com", siret: "123", login_url: "https://x" },
};

describe("BrevoMailer", () => {
  const originalFetch = globalThis.fetch;
  afterEach(() => {
    globalThis.fetch = originalFetch;
  });

  function stubFetch(response: () => Response | Promise<Response>) {
    const calls: { url: string; init: RequestInit }[] = [];
    globalThis.fetch = ((url: string, init: RequestInit) => {
      calls.push({ url, init });
      return Promise.resolve(response());
    }) as unknown as typeof fetch;
    return calls;
  }

  it("poste templateId, destinataire et paramètres à Brevo", async () => {
    const calls = stubFetch(() => new Response("{}", { status: 201 }));
    await (await mailer(configured)).send(message);

    assert.deepStrictEqual(calls.length, 1);
    assert.deepStrictEqual(calls[0].url, "https://brevo.example.com/smtp/email");
    assert.deepStrictEqual(JSON.parse(String(calls[0].init.body)), {
      to: [{ email: "u@example.com", name: "U" }],
      templateId: 12,
      params: message.params,
    });
    assert.ok(calls[0].init.signal instanceof AbortSignal);
  });

  it("sans clé API : rien n'est envoyé, le message va dans la boîte d'envoi", async () => {
    const calls = stubFetch(() => new Response("{}"));
    const m = await mailer({ ...configured, "notification.brevo.apiKey": "" });

    assert.deepStrictEqual(m.canSend("welcome"), false);
    await m.send(message);

    assert.deepStrictEqual(calls.length, 0);
    assert.deepStrictEqual(m.outbox, [message]);
  });

  it("sans ID de template : n'envoie pas", async () => {
    const calls = stubFetch(() => new Response("{}"));
    const m = await mailer(configured);

    assert.deepStrictEqual(m.canSend("exportError"), false);
    await m.send({ ...message, template: "exportError" });

    assert.deepStrictEqual(calls.length, 0);
    assert.deepStrictEqual(m.outbox.length, 1);
  });

  it("erreur HTTP : message court, sans clé API", async () => {
    stubFetch(() => new Response(`bad secret-key ${"x".repeat(10_000)}`, { status: 400 }));
    const m = await mailer(configured);

    await assert.rejects(m.send(message), (e: Error) => {
      assert.match(e.message, /400/);
      assert.ok(!e.message.includes("secret-key"));
      assert.ok(e.message.length < 2200);
      return true;
    });
  });

  it("erreur HTTP : garde le code Brevo, jamais le message (données du destinataire)", async () => {
    stubFetch(() =>
      new Response(JSON.stringify({ code: "invalid_parameter", message: "email alice@example.com is not valid" }), {
        status: 400,
      })
    );
    const m = await mailer(configured);

    await assert.rejects(m.send(message), (e: Error) => {
      assert.match(e.message, /400 invalid_parameter$/);
      assert.ok(!e.message.includes("alice@example.com"));
      return true;
    });
  });

  it("erreur réseau : n'expose pas la clé API", async () => {
    globalThis.fetch = (() => Promise.reject(new TypeError("connect secret-key"))) as unknown as typeof fetch;
    const m = await mailer(configured);

    await assert.rejects(m.send(message), (e: Error) => !e.message.includes("secret-key"));
  });

  describe("APP_ENV=shadow", () => {
    const saved = { NODE_ENV: process.env.NODE_ENV, APP_ENV: process.env.APP_ENV };
    afterEach(() => {
      setEnv("NODE_ENV", saved.NODE_ENV);
      setEnv("APP_ENV", saved.APP_ENV);
    });

    it("démarre sans Brevo malgré NODE_ENV=production", async () => {
      setEnv("NODE_ENV", "production");
      setEnv("APP_ENV", "shadow");
      await mailer({});
    });

    it("n'envoie rien même configuré", async () => {
      setEnv("APP_ENV", "shadow");
      const calls = stubFetch(() => new Response("{}", { status: 201 }));
      const m = await mailer(configured);
      await m.send(message);
      assert.deepStrictEqual(calls.length, 0);
      assert.deepStrictEqual(m.outbox.length, 0);
    });

    it("production sans Brevo refuse toujours de démarrer", async () => {
      setEnv("NODE_ENV", "production");
      setEnv("APP_ENV", "production");
      await assert.rejects(mailer({}), /BREVO_API_KEY/);
    });
  });
});
