import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { before, describe, it } from "node:test";
import { OPERATOR_EMAIL, OPERATOR_PASSWORD, TERRITORY_EMAIL, TERRITORY_PASSWORD } from "../../config.ts";
import { API } from "../../lib/API.ts";
import { env } from "../../lib/config.ts";
import { createOperatorJourney, toV3_5 } from "../../lib/journey.ts";

/**
 * Caractérisation des contrats publics de l'acquisition : statuts, enveloppe JSON-RPC (v3 à v3.4)
 * et problem details RFC 9457 (v3.5), authentification et erreurs de transport.
 */

const baseUrl = env("APIE2E_API_URL", "http://localhost:8080");
const appOrigin = env("APIE2E_APP_ORIGIN", "https://app.covoiturage.test");
const JSON_CT = /^application\/json/;
const PROBLEM_CT = /^application\/problem\+json/;

// deno-lint-ignore no-explicit-any
type Res = { status: number; type: string; body: any };

async function call(
  method: string,
  path: string,
  opts: { token?: string; cookie?: string; body?: unknown; raw?: string } = {},
): Promise<Res> {
  const headers: Record<string, string> = { Accept: "application/json" };
  if (opts.body !== undefined || opts.raw !== undefined) headers["Content-Type"] = "application/json";
  if (opts.token) headers.Authorization = `Bearer ${opts.token}`;
  if (opts.cookie) {
    headers.Cookie = opts.cookie;
    headers.Origin = appOrigin;
  }
  const res = await fetch(new URL(path, baseUrl), {
    method,
    headers,
    body: opts.raw ?? (opts.body === undefined ? undefined : JSON.stringify(opts.body)),
  });
  const text = await res.text();
  let body: unknown = text;
  try {
    body = JSON.parse(text);
  } catch {
    // corps vide ou texte
  }
  return { status: res.status, type: res.headers.get("content-type") ?? "", body };
}

function rpcError(res: Res, status: number, code: number, message: string) {
  assert.strictEqual(res.status, status);
  assert.match(res.type, JSON_CT);
  assert.strictEqual(res.body.jsonrpc, "2.0");
  assert.strictEqual(res.body.id, 1);
  assert.strictEqual(res.body.error.code, code);
  assert.strictEqual(res.body.error.message, message);
}

function problem(res: Res, status: number, slug: string) {
  assert.strictEqual(res.status, status);
  assert.match(res.type, PROBLEM_CT);
  assert.strictEqual(res.body.status, status);
  assert.ok(String(res.body.type).endsWith(`/v3.5/problems/${slug}`), res.body.type);
  assert.strictEqual(typeof res.body.title, "string");
  assert.strictEqual(typeof res.body.detail, "string");
}

// Trajet récent avec des identités propres : aucune règle de fraude ne le rejette.
async function freshJourney() {
  const id = randomUUID();
  const start = new Date(Date.now() - 2 * 3600_000).toISOString();
  return await createOperatorJourney({ operator_journey_id: id, start: { datetime: start, lat: 48.73, lon: 2.27 } });
}

const statusKeys = [
  "anomaly_error_details",
  "created_at",
  "fraud_error_labels",
  "journey_id",
  "operator_journey_id",
  "status",
  "terms_violation_details",
];

let token = "";
let territoryCookie = "";

before(async () => {
  const http = new API();
  const operator = await http.callback<{ operator_id: number }>(OPERATOR_EMAIL, OPERATOR_PASSWORD);
  const { access_key, secret_key } = await http.createCredentials(operator.operator_id);
  await http.authenticate(access_key, secret_key);
  token = http.token!;

  const login = await fetch(new URL("/auth/test/callback", baseUrl), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email: TERRITORY_EMAIL, password: TERRITORY_PASSWORD }),
  });
  await login.body?.cancel();
  territoryCookie = (login.headers.get("set-cookie") ?? "").split(";")[0];
});

describe("Acquisition v3 : enveloppe JSON-RPC", () => {
  it("POST, doublon, statut, PATCH, annulation", async () => {
    const journey = await freshJourney();
    const id = journey.operator_journey_id;

    const created = await call("POST", "/v3/journeys", { token, body: journey });
    assert.strictEqual(created.status, 201);
    assert.deepStrictEqual(Object.keys(created.body).sort(), ["id", "jsonrpc", "result"]);
    assert.strictEqual(created.body.result.data.operator_journey_id, id);
    assert.strictEqual(created.body.result.meta, null);

    const dup = await call("POST", "/v3/journeys", { token, body: journey });
    rpcError(dup, 409, -32509, "Conflict");
    assert.match(dup.body.error.data, /^Carpool already registered at /);

    const status = await call("GET", `/v3/journeys/${id}`, { token });
    assert.strictEqual(status.status, 200);
    assert.deepStrictEqual(Object.keys(status.body).sort(), statusKeys);
    assert.strictEqual(status.body.operator_journey_id, id);

    const { start, end } = journey;
    const patch = await call("PATCH", `/v3/journeys/${id}`, {
      token,
      body: {
        operator_journey_id: id,
        operator_class: "B",
        incentives: [],
        start,
        end,
        distance: journey.distance + 1,
      },
    });
    assert.strictEqual(patch.status, 200);
    assert.strictEqual(patch.body, "");

    const patchBody = { operator_class: "B", incentives: [], start, end, distance: journey.distance + 1 };
    const future = { ...end, datetime: new Date(Date.now() + 3600_000).toISOString() };
    const late = await call("PATCH", `/v3/journeys/${id}`, { token, body: { ...patchBody, end: future } });
    rpcError(late, 400, -32602, "Invalid params");
    assert.strictEqual(late.body.error.data, "La fin du trajet ne peut pas être dans le futur");

    const cancel = await call("POST", `/v3/journeys/${id}/cancel`, { token, body: { code: "E2E_1", message: "test" } });
    assert.strictEqual(cancel.status, 200);
    assert.deepStrictEqual(cancel.body, { id: 1, jsonrpc: "2.0" });
    assert.strictEqual((await call("GET", `/v3/journeys/${id}`, { token })).body.status, "canceled");

    const canceled = await call("PATCH", `/v3/journeys/${id}`, { token, body: patchBody });
    rpcError(canceled, 409, -32509, "Conflict");
    assert.strictEqual(canceled.body.error.data, "Journey is canceled and cannot be updated");
    assert.strictEqual((await call("GET", `/v3/journeys/${id}`, { token })).body.status, "canceled");
  });

  it("erreurs de validation et de dates", async () => {
    const journey = await freshJourney();
    const invalid = await call("POST", "/v3/journeys", { token, body: { ...journey, distance: 0 } });
    rpcError(invalid, 400, -32602, "Invalid params");
    assert.deepStrictEqual(invalid.body.error.data, ["/distance: must be > 0"]);

    const future = new Date(Date.now() + 3600_000).toISOString();
    const late = await call("POST", "/v3/journeys", {
      token,
      body: { ...journey, end: { ...journey.end, datetime: future } },
    });
    rpcError(late, 422, -32700, "Parse error");
    assert.strictEqual(late.body.error.data, "Journeys cannot happen in the future");

    const list = await call("GET", "/v3/journeys", { token });
    rpcError(list, 400, -32602, "Invalid params");
    assert.deepStrictEqual(list.body.error.data, [": must have required property 'status'"]);

    rpcError(await call("GET", "/v3/journeys?status=ok&offset=10001", { token }), 400, -32602, "Invalid params");
    rpcError(await call("GET", "/v3/journeys?status=ok&limit=10abc", { token }), 400, -32602, "Invalid params");
    rpcError(await call("GET", "/v3/journeys?status=ok&offset=1e3", { token }), 400, -32602, "Invalid params");
    rpcError(await call("GET", `/v3/journeys/${randomUUID()}`, { token }), 404, -32504, "Not found");
    rpcError(
      await call("POST", `/v3/journeys/${randomUUID()}/cancel`, { token, body: { code: "X" } }),
      404,
      -32504,
      "Not found",
    );
  });

  it("authentification et droits", async () => {
    const anon = await call("GET", "/v3/journeys?status=ok");
    assert.strictEqual(anon.status, 401);
    assert.deepStrictEqual(anon.body, {
      id: 1,
      jsonrpc: "2.0",
      error: { code: 401, data: "Error", message: "Unauthorized Error" },
    });
    assert.deepStrictEqual((await call("GET", "/v3/journeys?status=ok", { token: "not-a-jwt" })).body, anon.body);

    const forbidden = await call("POST", "/v3/journeys", { cookie: territoryCookie, body: await freshJourney() });
    rpcError(forbidden, 403, -32503, "Forbidden Error");
    assert.strictEqual(forbidden.body.error.data, "Invalid permissions");
  });

  it("transport : JSON illisible, corps trop gros, version inconnue", async () => {
    rpcError(await call("POST", "/v3/journeys", { token, raw: '{"a":' }), 400, 400, "Bad Request");
    const big = JSON.stringify({ pad: "x".repeat(2 * 1024 * 1024 + 10) });
    rpcError(await call("POST", "/v3/journeys", { token, raw: big }), 413, 413, "Payload Too Large");
    assert.strictEqual((await call("GET", "/v4/journeys?status=ok", { token })).status, 404);
  });
});

describe("Acquisition v3.5 : réponses brutes et problem details", () => {
  it("POST, doublon, statut, PATCH, annulation", async () => {
    const journey = toV3_5(await freshJourney());
    const id = journey.operator_journey_id as string;

    const created = await call("POST", "/v3.5/journeys", { token, body: journey });
    assert.strictEqual(created.status, 201);
    assert.match(created.type, JSON_CT);
    assert.deepStrictEqual(Object.keys(created.body).sort(), ["created_at", "operator_journey_id"]);

    problem(await call("POST", "/v3.5/journeys", { token, body: journey }), 409, "journey-already-exists");

    const status = await call("GET", `/v3.5/journeys/${id}`, { token });
    assert.strictEqual(status.status, 200);
    assert.deepStrictEqual(Object.keys(status.body).sort(), statusKeys);

    const { start, end, distance } = journey as { start: unknown; end: unknown; distance: number };
    const body = { operator_class: "B", incentives: [], start, end, distance: distance + 1 };
    assert.strictEqual((await call("PATCH", `/v3.5/journeys/${id}`, { token, body })).status, 200);
    problem(
      await call("PATCH", `/v3.5/journeys/${id}`, { token, body: { ...body, operator_journey_id: id } }),
      400,
      "validation-error",
    );

    const cancel = await call("POST", `/v3.5/journeys/${id}/cancel`, { token, body: { code: "E2E_1" } });
    assert.strictEqual(cancel.status, 200);
    assert.strictEqual(cancel.body, "");
    problem(await call("PATCH", `/v3.5/journeys/${id}`, { token, body }), 409, "journey-canceled");
  });

  it("erreurs de validation : champ et message en français", async () => {
    const journey = toV3_5(await freshJourney());
    const invalid = await call("POST", "/v3.5/journeys", { token, body: { ...journey, distance: 0 } });
    problem(invalid, 400, "validation-error");
    assert.deepStrictEqual(invalid.body.errors, [
      { field: "/distance", message: "La valeur doit être strictement supérieure à 0." },
    ]);

    const list = await call("GET", "/v3.5/journeys", { token });
    problem(list, 400, "validation-error");
    assert.deepStrictEqual(list.body.errors, [{ field: "", message: "La propriété « status » est obligatoire." }]);
    problem(await call("GET", "/v3.5/journeys?status=ok&limit=1e3", { token }), 400, "validation-error");

    problem(await call("GET", `/v3.5/journeys/${randomUUID()}`, { token }), 404, "not-found");
  });

  it("authentification, droits et transport", async () => {
    problem(await call("GET", "/v3.5/journeys?status=ok"), 401, "unauthorized");
    problem(await call("GET", "/v3.5/journeys?status=ok", { token: "not-a-jwt" }), 401, "unauthorized");
    problem(await call("POST", "/v3.5/journeys", { cookie: territoryCookie, body: {} }), 403, "forbidden");
    problem(await call("POST", "/v3.5/journeys", { token, raw: '{"a":' }), 400, "invalid-request");
    const big = JSON.stringify({ pad: "x".repeat(2 * 1024 * 1024 + 10) });
    problem(await call("POST", "/v3.5/journeys", { token, raw: big }), 413, "payload-too-large");
  });
});
