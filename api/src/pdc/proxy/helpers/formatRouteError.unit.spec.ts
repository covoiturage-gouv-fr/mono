import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  NotFoundException,
  ServiceUnavailableException,
  UnexpectedException,
  UnprocessableRequestException,
} from "@/ilos/common/index.ts";
import { formatRouteError, violationMessages } from "./formatRouteError.ts";

describe("formatRouteError", () => {
  it("keeps typed 4xx message (plain)", () => {
    const { status, body } = formatRouteError(new NotFoundException("no such thing"), false);
    assert.deepStrictEqual(status, 404);
    assert.deepStrictEqual(body, "no such thing");
  });

  it("keeps typed 4xx rpcError (rpc)", () => {
    const e = new NotFoundException("no such thing");
    const { status, body } = formatRouteError(e, true);
    assert.deepStrictEqual(status, 404);
    assert.deepStrictEqual(body, { jsonrpc: "2.0", id: 1, error: e.rpcError });
  });

  it("masks raw Error as 500 (plain)", () => {
    const { status, body } = formatRouteError(new Error('relation "foo" does not exist'), false);
    assert.deepStrictEqual(status, 500);
    assert.deepStrictEqual(body, { error: "Internal Server Error" });
  });

  it("masks raw Error as 500 (rpc)", () => {
    const { status, body } = formatRouteError(new TypeError("Cannot read properties of undefined"), true);
    assert.deepStrictEqual(status, 500);
    assert.deepStrictEqual(body, {
      jsonrpc: "2.0",
      id: 1,
      error: { code: 500, data: "Error", message: "Internal Server Error" },
    });
  });

  it("masks UnexpectedException (httpCode 500) even with a custom message", () => {
    const { status, body } = formatRouteError(new UnexpectedException("pg: password authentication failed"), true);
    assert.deepStrictEqual(status, 500);
    assert.deepStrictEqual(body, {
      jsonrpc: "2.0",
      id: 1,
      error: { code: 500, data: "Error", message: "Internal Server Error" },
    });
  });

  it("503 : message fixe, jamais celui de l'erreur (plain)", () => {
    const e = Object.assign(new Error("upstream secret"), { httpCode: 503 });
    assert.deepStrictEqual(formatRouteError(e, false), {
      status: 503,
      body: { error: "Service momentanément indisponible" },
    });
  });

  it("503 : message fixe (rpc)", () => {
    const { status, body } = formatRouteError(new ServiceUnavailableException("upstream secret"), true);
    assert.deepStrictEqual(status, 503);
    assert.deepStrictEqual(body, {
      jsonrpc: "2.0",
      id: 1,
      error: { code: 503, data: "Error", message: "Service momentanément indisponible" },
    });
  });

  it("handles non-Error throws", () => {
    const { status, body } = formatRouteError("boom", false);
    assert.deepStrictEqual(status, 500);
    assert.deepStrictEqual(body, { error: "Internal Server Error" });
  });
  it("relaie les messages de violation d'un 400 (liste de chaînes)", () => {
    const err = { httpCode: 400, message: "Invalid params", rpcError: { data: ["email : Expected a valid email"] } };
    assert.deepStrictEqual(formatRouteError(err, false), { status: 400, body: ["email : Expected a valid email"] });
  });

  // ajv rend des objets décrivant le DTO : chemins, mots-clés, contraintes, valeur reçue.
  it("ne relaie pas la structure du DTO produite par ajv", () => {
    const err = {
      httpCode: 400,
      message: "Invalid params",
      rpcError: { data: [{ instancePath: "/siret", keyword: "pattern", params: { pattern: "^[0-9]{14}$" } }] },
    };
    assert.deepStrictEqual(formatRouteError(err, false), { status: 400, body: { error: "Invalid params" } });
  });

  it("garde le message d'un 403 sans le détail du périmètre refusé", () => {
    const err = { httpCode: 403, message: "Interdit", rpcError: { data: { scope: "territory_id", value: 2 } } };
    assert.deepStrictEqual(formatRouteError(err, false), { status: 403, body: { error: "Interdit" } });
  });

  it("filtre aussi le champ data de la réponse JSON-RPC", () => {
    const err = {
      httpCode: 400,
      message: "Invalid params",
      rpcError: { code: -32602, message: "Invalid params", data: [{ instancePath: "/siret" }] },
    };
    assert.deepStrictEqual(formatRouteError(err, true), {
      status: 400,
      body: { jsonrpc: "2.0", id: 1, error: { code: -32602, message: "Invalid params", data: undefined } },
    });
  });

  it("relaie le motif de refus d'un trajet (422 JSON-RPC)", () => {
    const data = {
      terms_violation_labels: ["too_many_trips_by_day"],
      terms_violation_error_details: [
        { label: "too_many_trips_by_day", metas: { driver: 5, passenger: 1, limit: 4 } },
      ],
    };
    const err = new UnprocessableRequestException(data);
    assert.deepStrictEqual(formatRouteError(err, true), {
      status: 422,
      body: { jsonrpc: "2.0", id: 1, error: { code: -32422, message: "Unprocessable Request", data } },
    });
  });

  it("ne relaie que les champs du motif de refus", () => {
    const err = new UnprocessableRequestException({ terms_violation_labels: ["expired"], driver: { phone: "+33" } });
    assert.deepStrictEqual(formatRouteError(err, true).body, {
      jsonrpc: "2.0",
      id: 1,
      error: { code: -32422, message: "Unprocessable Request", data: { terms_violation_labels: ["expired"] } },
    });
  });

  it("ne relaie que label et les compteurs de metas dans les détails du refus", () => {
    const data = violationMessages({
      terms_violation_labels: ["too_many_trips_by_day"],
      terms_violation_error_details: [
        { label: "too_many_trips_by_day", metas: { driver: 5, passenger: 1, limit: 4, phone: "+33" }, phone: "+33" },
        { label: "expired", identity_key: "abc" },
        { metas: { driver: 1 } },
      ],
    });
    assert.deepStrictEqual(data, {
      terms_violation_labels: ["too_many_trips_by_day"],
      terms_violation_error_details: [
        { label: "too_many_trips_by_day", metas: { driver: 5, passenger: 1, limit: 4 } },
        { label: "expired" },
      ],
    });
  });

  it("violationMessages: chaîne, liste de chaînes, rien d'autre", () => {
    assert.deepStrictEqual(violationMessages("Start should be before end"), "Start should be before end");
    assert.deepStrictEqual(violationMessages(["a", "b"]), ["a", "b"]);
    assert.deepStrictEqual(violationMessages([]), undefined);
    assert.deepStrictEqual(violationMessages(["a", { b: 1 }]), undefined);
    assert.deepStrictEqual(violationMessages({ message: "x" }), undefined);
    assert.deepStrictEqual(violationMessages(undefined), undefined);
  });
});

describe("formatRouteError (v3.5+, problem+json)", () => {
  it("404 : type not-found, détail relayé", () => {
    const { status, body } = formatRouteError(new NotFoundException("Campagne introuvable"), true, true);
    assert.deepStrictEqual(status, 404);
    assert.deepStrictEqual(body, {
      type: "https://tech.covoiturage.beta.gouv.fr/problems/not-found",
      title: "Ressource introuvable",
      status: 404,
      detail: "Campagne introuvable",
    });
  });

  it("422 : motifs de refus gardés en extension", () => {
    const data = {
      terms_violation_labels: ["too_many_trips_by_day"],
      terms_violation_error_details: [{ label: "too_many_trips_by_day" }],
    };
    const { status, body } = formatRouteError(new UnprocessableRequestException(data), true, true);
    assert.deepStrictEqual(status, 422);
    assert.deepStrictEqual(body, {
      type: "https://tech.covoiturage.beta.gouv.fr/problems/terms-violation",
      title: "Trajet non conforme",
      status: 422,
      detail: "Le trajet ne respecte pas les conditions d'enregistrement.",
      ...data,
    });
  });

  it("500 : about:blank sans détail interne", () => {
    const { status, body } = formatRouteError(new Error("pg: password authentication failed"), true, true);
    assert.deepStrictEqual(status, 500);
    assert.deepStrictEqual(JSON.stringify(body).includes("password"), false);
    assert.deepStrictEqual((body as { type: string }).type, "about:blank");
  });

  it("503 : service-unavailable, sans le message de l'erreur", () => {
    const { status, body } = formatRouteError(new ServiceUnavailableException("upstream secret"), false, true);
    assert.deepStrictEqual(status, 503);
    assert.deepStrictEqual(
      (body as { type: string }).type,
      "https://tech.covoiturage.beta.gouv.fr/problems/service-unavailable",
    );
    assert.deepStrictEqual(JSON.stringify(body).includes("secret"), false);
  });

  it("v3.4 : corps JSON-RPC et brut inchangés", () => {
    const e = new NotFoundException("no such thing");
    assert.deepStrictEqual(formatRouteError(e, true, false).body, { jsonrpc: "2.0", id: 1, error: e.rpcError });
    assert.deepStrictEqual(formatRouteError(e, false, false).body, "no such thing");
  });
});
