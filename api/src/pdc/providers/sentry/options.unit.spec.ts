import assert from "node:assert/strict";
import type { AddressInfo } from "node:net";
import { afterEach, beforeEach, describe, it } from "node:test";
import express from "express";
import { Sentry, setupExpressErrorHandler } from "./Sentry.ts";
import { sentryOptions } from "./options.ts";
import { shouldHandleError } from "./scrub.ts";

type SentryEvent = { exception: { values: { value: string }[] }; request?: Record<string, unknown> };
type Envelope = [unknown, [{ type: string }, SentryEvent][]];

describe("sentryOptions", () => {
  it("préfixe la release et ne configure aucun tracing", () => {
    const options = sentryOptions({ dsn: "https://k@o.example/1", environment: "test", release: "1.2.3" });
    assert.equal(options.dsn, "https://k@o.example/1");
    assert.equal(options.environment, "test");
    assert.equal(options.release, "pdc-api@1.2.3");
    assert.equal(options.tracesSampleRate, undefined);
    assert.equal(options.tracesSampler, undefined);
  });
});

describe("Sentry (init + Express)", () => {
  let envelopes: Envelope[];
  let server: ReturnType<ReturnType<typeof express>["listen"]>;
  let base: string;

  const events = () =>
    envelopes.flatMap(([, items]) => items.filter(([header]) => header.type === "event")).map(([, event]) => event);

  beforeEach(async () => {
    envelopes = [];
    Sentry.init({
      ...sentryOptions({ dsn: "https://k@o.example/1", environment: "test", release: "1.2.3" }),
      transport: () => ({
        send: (envelope: unknown) => {
          envelopes.push(envelope as Envelope);
          return Promise.resolve({});
        },
        flush: () => Promise.resolve(true),
      }),
    });

    const app = express();
    app.use(express.text());
    app.post("/boom", () => {
      throw new Error("boom");
    });
    app.post("/denied", () => {
      throw Object.assign(new Error("denied"), { httpCode: 401 });
    });
    setupExpressErrorHandler(app, { shouldHandleError });
    app.use((_err: unknown, _req: unknown, res: express.Response, _next: unknown) => {
      res.status(500).end();
    });
    server = app.listen(0);
    base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  afterEach(async () => {
    server.close();
    await Sentry.close(100);
  });

  const post = (path: string) =>
    fetch(base + path, {
      method: "POST",
      headers: { authorization: "Bearer secret", cookie: "sid=secret", "content-type": "text/plain" },
      body: "payload-secret",
    });

  it("capture les erreurs 5xx sans cookies, en-têtes ni corps de requête", async () => {
    await post("/boom");
    await Sentry.flush(500);
    const [event] = events();
    assert.ok(event, "un évènement est attendu");
    assert.equal(event.exception.values[0].value, "boom");
    for (const key of ["headers", "cookies", "data"]) {
      assert.ok(!(key in (event.request ?? {})), `request.${key} doit être absent`);
    }
    const serialised = JSON.stringify(event);
    for (const secret of ["Bearer secret", "sid=secret", "payload-secret"]) {
      assert.ok(!serialised.includes(secret), `${secret} ne doit pas fuiter`);
    }
  });

  it("ignore les erreurs 4xx", async () => {
    await post("/denied");
    await Sentry.flush(500);
    assert.equal(events().length, 0);
  });

  it("beforeSend retire cookies, data et en-têtes sensibles des évènements manuels", async () => {
    Sentry.captureEvent({
      message: "manuel",
      request: { cookies: { sid: "1" }, data: "d", headers: { Authorization: "x", "user-agent": "curl" } },
    });
    await Sentry.flush(500);
    const [event] = events();
    assert.deepStrictEqual(event.request, { headers: { "user-agent": "curl" } });
  });
});
