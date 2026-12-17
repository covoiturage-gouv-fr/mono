import process from "node:process";
import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import {
  ConflictException,
  ForbiddenException,
  InvalidParamsException,
  NotFoundException,
  ParseErrorException,
  ServiceUnavailableException,
  UnauthorizedException,
  UnprocessableRequestException,
} from "@/ilos/common/index.ts";
import type { Request, Response } from "dep:express";
import {
  internalProblem,
  problem,
  problemDoc,
  problemFromError,
  PROBLEMS,
  problemTypeUri,
  requestApiVersion,
  sendProblem,
  wantsProblem,
} from "./problemDetails.ts";
import { frenchDetail } from "./frenchMessages.ts";

const req = (originalUrl?: string) => ({ originalUrl }) as Request;
const T = "https://tech.covoiturage.beta.gouv.fr/problems/";

describe("wantsProblem", () => {
  it("vrai à partir de /v3.5, faux avant et sans version", () => {
    const wants = (url?: string) => wantsProblem(req(url));
    assert.deepStrictEqual(wants("/v3.5/journeys"), true);
    assert.deepStrictEqual(wants("/v3.6/journeys/x/cancel?a=1"), true);
    assert.deepStrictEqual(wants("/v3.4/journeys"), false);
    assert.deepStrictEqual(wants("/v3.3/journeys"), false);
    assert.deepStrictEqual(wants("/v3/journeys"), false);
    assert.deepStrictEqual(wants("/journeys"), false);
    assert.deepStrictEqual(wants("/"), false);
    assert.deepStrictEqual(wants(undefined), false);
  });

  it("lit la version dans le premier segment", () => {
    assert.deepStrictEqual(requestApiVersion(req("/v3.5/journeys?x=/v3.4")), "v3.5");
  });
});

describe("problem", () => {
  it("construit type, titre, statut et détail par défaut", () => {
    assert.deepStrictEqual(problem("not-found"), {
      type: `${T}not-found`,
      title: "Ressource introuvable",
      status: 404,
      detail: "La ressource demandée n'existe pas.",
    });
  });

  it("catalogue : un statut par type, titres en français non vides", () => {
    for (const [slug, { status, title }] of Object.entries(PROBLEMS)) {
      assert.deepStrictEqual(problem(slug as keyof typeof PROBLEMS).status, status);
      assert.deepStrictEqual(title.length > 0, true);
    }
    assert.deepStrictEqual(Object.keys(PROBLEMS).length, 14);
  });
});

describe("problemFromError", () => {
  it("validation ajv : champs et messages", () => {
    const e = new InvalidParamsException(["/start/lat: must be number", "/driver: must have required property 'x'"]);
    assert.deepStrictEqual(problemFromError(e), {
      type: `${T}validation-error`,
      title: "Erreur de validation",
      status: 400,
      detail: "Les paramètres de la requête sont invalides.",
      errors: [
        { field: "/start/lat", message: "La valeur doit être un nombre." },
        { field: "/driver", message: "La propriété « x » est obligatoire." },
      ],
    });
  });

  it("validation des campagnes : « champ : message » devient un pointeur JSON", () => {
    const p = problemFromError(
      new InvalidParamsException(["date_debut : Date invalide", "operator_ids.0 : Valeur requise"]),
    );
    assert.deepStrictEqual(p.errors, [
      { field: "/date_debut", message: "Date invalide" },
      { field: "/operator_ids/0", message: "Valeur requise" },
    ]);
  });

  it("validation avec message seul : détail repris", () => {
    const p = problemFromError(new InvalidParamsException("La fin du trajet ne peut pas être dans le futur"));
    assert.deepStrictEqual(p.type, `${T}validation-error`);
    assert.deepStrictEqual(p.detail, "La fin du trajet ne peut pas être dans le futur");
    assert.deepStrictEqual("errors" in p, false);
  });

  it("ne relaie pas la structure ajv brute", () => {
    const p = problemFromError(new InvalidParamsException([{ instancePath: "/siret", keyword: "pattern" }]));
    assert.deepStrictEqual(p.detail, "Les paramètres de la requête sont invalides.");
    assert.deepStrictEqual("errors" in p, false);
  });

  it("400 de lecture (ParseError) : invalid-request seulement via le slug explicite", () => {
    assert.deepStrictEqual(
      problemFromError(new ParseErrorException("x"), { slug: "invalid-request" }).type,
      `${T}invalid-request`,
    );
  });

  it("messages ajv traduits en français, pointeurs inchangés", () => {
    const p = problemFromError(
      new InvalidParamsException([
        '/siret: must match pattern "^[0-9]{14}$"',
        "/driver: must have required property 'x'",
        "/extra: must NOT have additional properties",
        "/seats: must be integer",
        "/distance: must be >= 0",
        "/a: must not-yet-known",
      ]),
    );
    assert.deepStrictEqual(p.errors, [
      { field: "/siret", message: "La valeur ne respecte pas le motif attendu ^[0-9]{14}$." },
      { field: "/driver", message: "La propriété « x » est obligatoire." },
      { field: "/extra", message: "Propriété non autorisée." },
      { field: "/seats", message: "La valeur doit être un entier." },
      { field: "/distance", message: "La valeur doit être supérieure ou égale à 0." },
      { field: "/a", message: "La valeur est invalide." },
    ]);
  });

  it("détails des bornes de dates et des identifiants en français, dates conservées", () => {
    const cases: [string, string][] = [
      ["Start should be before end", "Le début doit être antérieur à la fin."],
      ["End should be before now", "La fin ne peut pas être dans le futur."],
      ["Start should be after 2026-09-10T00:00:00.000Z", "Le début doit être après le 2026-09-10T00:00:00.000Z."],
      ["End should be before Wed Dec 09 2026", "La fin doit être avant le Wed Dec 09 2026."],
      ["driver.identity should have a phone or phone_trunc", "driver.identity doit avoir un phone ou un phone_trunc."],
      ["territory not found (42)", "Territoire introuvable (42)."],
      [
        "Operator ID mismatch: expected 1, got 2",
        "L'identifiant de l'opérateur ne correspond pas à celui de votre compte.",
      ],
      ["Service is not reachable from proxy", "Ce service n'est pas accessible depuis ce canal."],
      ["No permissions defined", "Aucun droit n'est défini pour cette ressource."],
    ];
    for (const [en, fr] of cases) assert.deepStrictEqual(frenchDetail(en), fr);
    assert.deepStrictEqual(
      problemFromError(new InvalidParamsException("Start should be before end")).detail,
      "Le début doit être antérieur à la fin.",
    );
  });

  it("détail déjà en français ou inconnu conservé", () => {
    assert.deepStrictEqual(frenchDetail("Campagne introuvable"), "Campagne introuvable");
    assert.deepStrictEqual(
      frenchDetail("La fin du trajet ne peut pas être dans le futur"),
      "La fin du trajet ne peut pas être dans le futur",
    );
  });

  it("détails anglais : 401 sans message de bibliothèque, 403 et 404 en français", () => {
    assert.deepStrictEqual(
      problemFromError(new UnauthorizedException("JWS Protected Header is invalid")).detail,
      "Authentification requise ou invalide.",
    );
    assert.deepStrictEqual(
      problemFromError(new ForbiddenException("Invalid permissions")).detail,
      "Vous n'avez pas les droits pour cette ressource.",
    );
    assert.deepStrictEqual(
      problemFromError(new NotFoundException("No record has been updated")).detail,
      "Aucun trajet n'a été mis à jour : la ressource demandée n'existe pas.",
    );
  });

  it("401, 403, 404", () => {
    assert.deepStrictEqual(problemFromError(new UnauthorizedException("No token provided")).type, `${T}unauthorized`);
    assert.deepStrictEqual(
      problemFromError(new ForbiddenException("Campagne en lecture seule")).detail,
      "Campagne en lecture seule",
    );
    assert.deepStrictEqual(problemFromError(new NotFoundException("Campagne introuvable")).status, 404);
  });

  it("409 : type porté par l'exception, sinon conflit de campagne", () => {
    const dup = new ConflictException("x", {
      type: "journey-already-exists",
      detail: "Ce trajet est déjà enregistré.",
    });
    assert.deepStrictEqual(problemFromError(dup).type, `${T}journey-already-exists`);
    assert.deepStrictEqual(problemFromError(dup).detail, "Ce trajet est déjà enregistré.");
    assert.deepStrictEqual(problemFromError(new ConflictException("Campagne publiée")).type, `${T}campaign-conflict`);
    assert.deepStrictEqual(
      problemFromError(new ConflictException("q", { type: "quota-reached" })).type,
      `${T}quota-reached`,
    );
  });

  it("422 : motifs de refus en extension, journey-expired selon le type", () => {
    const data = {
      terms_violation_labels: ["too_many_trips_by_day"],
      terms_violation_error_details: [{ label: "too_many_trips_by_day", metas: { driver: 5, passenger: 1, limit: 4 } }],
    };
    assert.deepStrictEqual(problemFromError(new UnprocessableRequestException(data)), {
      type: `${T}terms-violation`,
      title: "Trajet non conforme",
      status: 422,
      detail: "Le trajet ne respecte pas les conditions d'enregistrement.",
      ...data,
    });
    const expired = new UnprocessableRequestException({ terms_violation_labels: ["expired"] }, {
      type: "journey-expired",
    });
    const p = problemFromError(expired);
    assert.deepStrictEqual(p.type, `${T}journey-expired`);
    assert.deepStrictEqual(p.terms_violation_labels, ["expired"]);
  });

  it("503 sans détail interne, 500 masqué", () => {
    assert.deepStrictEqual(
      problemFromError(new ServiceUnavailableException("jwks timeout")).type,
      `${T}service-unavailable`,
    );
    const p = problemFromError(new Error('relation "x" does not exist'));
    assert.deepStrictEqual(p, {
      type: "about:blank",
      title: "Internal Server Error",
      status: 500,
      detail: "Une erreur interne est survenue.",
    });
  });

  it("statut 4xx hors catalogue : about:blank", () => {
    const p = problemFromError({ httpCode: 405, message: "x" });
    assert.deepStrictEqual([p.type, p.status, p.title], ["about:blank", 405, "Method Not Allowed"]);
  });
});

describe("sendProblem", () => {
  const mock = () => {
    const headers: Record<string, string> = {};
    const out = { code: 0, body: undefined as unknown };
    const res = {
      set: (k: string, v: string) => (headers[k] = v),
      status(c: number) {
        out.code = c;
        return { json: (b: unknown) => (out.body = b) };
      },
    };
    return { res: res as unknown as Response, headers, out };
  };

  it("pose le type de contenu et le statut", () => {
    const { res, headers, out } = mock();
    sendProblem(res, problem("forbidden"));
    assert.deepStrictEqual(headers["Content-Type"], "application/problem+json");
    assert.deepStrictEqual(out.code, 403);
    assert.deepStrictEqual("Retry-After" in headers, false);
  });

  it("503 : Retry-After", () => {
    const { res, headers } = mock();
    sendProblem(res, problem("service-unavailable"));
    assert.deepStrictEqual(headers["Retry-After"], "5");
  });
});

describe("type résolvable (v3.5+)", () => {
  const withApi = (url: string | undefined, fn: () => void) => {
    const before = process.env["APP_API_URL"];
    if (url === undefined) delete process.env["APP_API_URL"];
    else process.env["APP_API_URL"] = url;
    try {
      fn();
    } finally {
      if (before === undefined) delete process.env["APP_API_URL"];
      else process.env["APP_API_URL"] = before;
    }
  };
  const send = (originalUrl: string, body = problem("validation-error")) => {
    let out: { type: string } | undefined;
    const res = {
      req: { originalUrl },
      set: () => {},
      status: () => ({ json: (b: { type: string }) => (out = b) }),
    } as unknown as Response;
    sendProblem(res, body);
    return out?.type;
  };

  it("problemTypeUri : origine publique + version + slug, sans double barre", () => {
    withApi("https://api.demo.covoiturage.beta.gouv.fr/", () =>
      assert.deepStrictEqual(
        problemTypeUri("v3.5", "validation-error"),
        "https://api.demo.covoiturage.beta.gouv.fr/v3.5/problems/validation-error",
      ));
    withApi(
      undefined,
      () =>
        assert.deepStrictEqual(problemTypeUri("v3.6", "not-found"), "http://localhost:8080/v3.6/problems/not-found"),
    );
  });

  it("sendProblem réécrit le type avec la version de la requête", () => {
    withApi("https://api.example.test", () => {
      assert.deepStrictEqual(send("/v3.5/journeys"), "https://api.example.test/v3.5/problems/validation-error");
      assert.deepStrictEqual(send("/v3.6/x?a=1"), "https://api.example.test/v3.6/problems/validation-error");
    });
  });

  it("v3.3, v3.4, version anormale et about:blank restent inchangés", () => {
    withApi("https://api.example.test", () => {
      assert.deepStrictEqual(send("/v3.4/journeys"), `${T}validation-error`);
      assert.deepStrictEqual(send("/v3.3/journeys"), `${T}validation-error`);
      assert.deepStrictEqual(send("/v3.5%22x/journeys"), `${T}validation-error`);
      assert.deepStrictEqual(send("/v3.5/journeys", internalProblem()), "about:blank");
    });
  });
});

describe("problemDoc", () => {
  it("fiche complète en v3.5", () => {
    assert.deepStrictEqual(problemDoc("v3.5", "journey-canceled"), {
      type: "http://localhost:8080/v3.5/problems/journey-canceled",
      title: "Trajet annulé",
      status: 409,
      description: PROBLEMS["journey-canceled"].description,
      action: PROBLEMS["journey-canceled"].action,
      documentation: "https://tech.covoiturage.beta.gouv.fr/#problem-journey-canceled",
    });
  });

  it("quota-reached et campaign-conflict : v3.6 seulement", () => {
    assert.deepStrictEqual(problemDoc("v3.5", "quota-reached"), undefined);
    assert.deepStrictEqual(problemDoc("v3.5", "campaign-conflict"), undefined);
    assert.deepStrictEqual(problemDoc("v3.6", "quota-reached")?.status, 409);
  });

  it("slug inconnu ou propriété héritée : rien", () => {
    assert.deepStrictEqual(problemDoc("v3.5", "nope"), undefined);
    assert.deepStrictEqual(problemDoc("v3.5", "constructor"), undefined);
  });

  it("chaque type a description et action non vides", () => {
    for (const [slug, p] of Object.entries(PROBLEMS)) {
      assert.deepStrictEqual(p.description.length > 0 && p.action.length > 0, true, slug);
    }
  });
});
