import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { scrubRequest, shouldHandleError } from "./scrub.ts";

const err = (props: object) => Object.assign(new Error("x"), props);

describe("scrubRequest", () => {
  it("retire authorization, cookie, cookies et data, garde le reste", () => {
    const event = {
      request: {
        url: "https://api.example/rpc",
        method: "POST",
        headers: { authorization: "Bearer x", cookie: "sid=1", "user-agent": "curl" },
        cookies: { sid: "1" },
        data: '{"secret":1}',
      },
    };
    const out = scrubRequest(event);
    assert.deepStrictEqual(out.request, {
      url: "https://api.example/rpc",
      method: "POST",
      headers: { "user-agent": "curl" },
    });
  });

  it("retire les en-têtes quelle que soit la casse", () => {
    const out = scrubRequest({ request: { headers: { Authorization: "x", Cookie: "y", "X-Api-Key": "k" } } });
    assert.deepStrictEqual(out.request?.headers, { "X-Api-Key": "k" });
  });

  it("retire la query string de l'URL et le champ query_string", () => {
    const out = scrubRequest({
      request: { url: "https://api.example/v3/x?token=abc&email=a@b.c#frag", query_string: "token=abc" },
    });
    assert.deepStrictEqual(out.request, { url: "https://api.example/v3/x" });
  });

  it("laisse une URL non analysable telle quelle, sans sa query", () => {
    const out = scrubRequest({ request: { url: "/v3/x?token=abc" } });
    assert.deepStrictEqual(out.request, { url: "/v3/x" });
  });

  it("accepte un évènement sans requête", () => {
    assert.deepStrictEqual(scrubRequest({}), {});
  });
});

describe("shouldHandleError", () => {
  it("capture les erreurs sans code (500 par défaut)", () => {
    assert.equal(shouldHandleError(new Error("boom")), true);
  });
  it("ignore les erreurs 4xx (httpCode, status, statusCode)", () => {
    assert.equal(shouldHandleError(err({ httpCode: 401 })), false);
    assert.equal(shouldHandleError(err({ status: 404 })), false);
    assert.equal(shouldHandleError(err({ statusCode: 422 })), false);
  });
  it("capture les erreurs 5xx", () => {
    assert.equal(shouldHandleError(err({ httpCode: 503 })), true);
    assert.equal(shouldHandleError(err({ status: 500 })), true);
  });
  it("httpCode prime sur status", () => {
    assert.equal(shouldHandleError(err({ httpCode: 400, status: 500 })), false);
  });
});
