import assert from "node:assert/strict";
import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import { after, before, describe, it } from "node:test";
import express from "express";
import { bodyMiddlewares, originGuard } from "./originGuard.ts";

const APP = "https://app.example";
const COOKIE = "pdc-session=s%3Aabc";
let server: Server;
let base: string;
let handled = 0;

const form = { "Content-Type": "application/x-www-form-urlencoded" };
const json = { "Content-Type": "application/json" };
const call = (method: string, headers: Record<string, string>, body?: string, path = "/v3/x") =>
  fetch(`${base}${path}`, { method, headers, body });

describe("originGuard", () => {
  before(async () => {
    const app = express();
    app.use(originGuard({ origins: [APP, "http://localhost:4200"], sessionName: "pdc-session" }));
    app.use(express.json());
    app.use((_req, res) => {
      handled++;
      res.json({ ok: true });
    });
    await new Promise<void>((resolve) => (server = app.listen(0, "127.0.0.1", resolve)));
    base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  after(() => new Promise((resolve) => server.close(resolve)));

  it("refuse en 415 un formulaire avec le cookie de session, sans atteindre la route", async () => {
    const before = handled;
    const res = await call("POST", { ...form, Cookie: COOKIE, Origin: APP }, "a=1");
    assert.equal(res.status, 415);
    assert.equal(handled, before);
  });

  it("refuse en 415 tout corps non JSON avec le cookie de session", async () => {
    for (const ct of ["application/x-www-form-urlencoded", "text/plain", "multipart/form-data; boundary=x"]) {
      const res = await call("PUT", { "Content-Type": ct, Cookie: COOKIE, Origin: APP }, "a=1");
      assert.equal(res.status, 415, ct);
    }
  });

  it("laisse passer un corps non JSON sans cookie ni Authorization (comportement inchangé)", async () => {
    for (const ct of ["application/x-www-form-urlencoded", "text/plain"]) {
      const res = await call("POST", { "Content-Type": ct }, "a=1");
      assert.equal(res.status, 200, ct);
    }
  });

  it("accepte du JSON avec le cookie et une origine autorisée", async () => {
    const res = await call("POST", { ...json, Cookie: COOKIE, Origin: APP }, "{}");
    assert.equal(res.status, 200);
  });

  it("refuse en 403 le cookie de session sans origine ou avec une origine inconnue", async () => {
    for (const origin of [undefined, "https://evil.beta.gouv.fr", "null", `${APP}.evil.example`]) {
      const headers: Record<string, string> = { ...json, Cookie: `other=1; ${COOKIE}` };
      if (origin) headers.Origin = origin;
      const res = await call("POST", headers, "{}");
      assert.equal(res.status, 403, String(origin));
    }
    const empty = await call("DELETE", { Cookie: COOKIE });
    assert.equal(empty.status, 403);
  });

  it("accepte un corps vide avec le cookie et une origine autorisée", async () => {
    const res = await call("POST", { Cookie: COOKIE, Origin: "http://localhost:4200" });
    assert.equal(res.status, 200);
  });

  it("laisse passer les clients Bearer sans origine, quel que soit le corps", async () => {
    const res = await call("POST", { ...form, Authorization: "Bearer t", Cookie: COOKIE }, "a=1");
    assert.equal(res.status, 200);
  });

  it("laisse passer les appels serveur sans cookie ni corps (purge du cache)", async () => {
    const res = await call("DELETE", { "X-Route-Cache-Auth": "t" }, undefined, "/cache");
    assert.equal(res.status, 200);
  });

  it("laisse passer GET et OPTIONS avec le cookie, sans origine", async () => {
    assert.equal((await call("GET", { Cookie: COOKIE })).status, 200);
    assert.equal((await call("OPTIONS", { Cookie: COOKIE })).status, 200);
  });

  it("ne confond pas un autre cookie avec celui de session", async () => {
    const res = await call("POST", { ...json, Cookie: "xpdc-session=1; pdc-session-old=2" }, "{}");
    assert.equal(res.status, 200);
  });

  it("répond en problem+json à partir de la v3.5", async () => {
    const res = await call("POST", { ...form, Cookie: COOKIE, Origin: APP }, "a=1", "/v3.5/x");
    assert.equal(res.status, 415);
    assert.equal(res.headers.get("content-type"), "application/problem+json; charset=utf-8");
    const denied = await call("POST", { ...json, Cookie: COOKIE }, "{}", "/v3.6/x");
    assert.equal(denied.status, 403);
    assert.equal(((await denied.json()) as { type: string }).type.endsWith("/forbidden"), true);
  });
});

describe("bodyMiddlewares", () => {
  let srv: Server;
  let url: string;
  before(async () => {
    const app = express();
    app.use(bodyMiddlewares({ origins: [APP], sessionName: "pdc-session" }));
    app.use((req, res) => res.json({ body: req.body }));
    await new Promise<void>((resolve) => (srv = app.listen(0, "127.0.0.1", resolve)));
    url = `http://127.0.0.1:${(srv.address() as AddressInfo).port}/v3/x`;
  });
  after(() => new Promise((resolve) => srv.close(resolve)));

  it("lit le JSON", async () => {
    const res = await fetch(url, { method: "POST", headers: json, body: '{"a":1}' });
    assert.deepStrictEqual(await res.json(), { body: { a: 1 } });
  });

  it("lit toujours le formulaire sans cookie (POST /auth/access_token)", async () => {
    const res = await fetch(url.replace("/v3/x", "/v3/auth/access_token"), {
      method: "POST",
      headers: form,
      body: "access_key=k&secret_key=s",
    });
    assert.equal(res.status, 200);
    assert.deepStrictEqual(await res.json(), { body: { access_key: "k", secret_key: "s" } });
  });

  it("lit toujours le formulaire en Bearer", async () => {
    const res = await fetch(url, { method: "POST", headers: { ...form, Authorization: "Bearer t" }, body: "a=1" });
    assert.deepStrictEqual(await res.json(), { body: { a: "1" } });
  });

  it("refuse le formulaire avec cookie avant lecture", async () => {
    const res = await fetch(url, { method: "POST", headers: { ...form, Cookie: COOKIE, Origin: APP }, body: "a=1" });
    assert.equal(res.status, 415);
  });
});
