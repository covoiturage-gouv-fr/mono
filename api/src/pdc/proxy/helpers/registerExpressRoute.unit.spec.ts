import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { ConflictException, InvalidParamsException } from "@/ilos/common/index.ts";
import express, { type Request, type Response } from "dep:express";
import { answer, privateRouteGuards } from "./registerExpressRoute.ts";

type Flags = Parameters<typeof answer>[1];

// Serveur réel : vérifie statut, type de contenu et corps tels que le client les reçoit.
async function call(flags: Flags, run: () => Promise<unknown>, raw: boolean) {
  const app = express();
  app.get("/", (_req: Request, res: Response) => answer(res, flags, run, raw));
  const server = app.listen(0);
  await new Promise((resolve) => server.once("listening", resolve));
  const { port } = server.address() as { port: number };
  try {
    const res = await fetch(`http://127.0.0.1:${port}/`);
    return { status: res.status, type: res.headers.get("content-type"), text: await res.text() };
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
}

const rpc = { successHttpCode: 201, rpcAnswerOnSuccess: true, rpcAnswerOnFailure: true };
const created = { operator_journey_id: "abc", created_at: "2026-12-08T10:00:00.000Z" };

describe("answer", () => {
  it("v3.4 : succès dans l'enveloppe JSON-RPC (inchangé)", async () => {
    const r = await call(rpc, () => Promise.resolve(created), false);
    assertEquals(r.status, 201);
    assertEquals(r.text, JSON.stringify({ jsonrpc: "2.0", id: 1, result: created }));
  });

  it("v3.5 : succès brut, sans enveloppe", async () => {
    const r = await call(rpc, () => Promise.resolve(created), true);
    assertEquals(r.status, 201);
    assertEquals(r.text, JSON.stringify(created));
  });

  it("v3.5 : succès sans résultat, corps vide", async () => {
    const r = await call({ ...rpc, successHttpCode: 200 }, () => Promise.resolve(undefined), true);
    assertEquals([r.status, r.text], [200, ""]);
  });

  it("v3.4 : erreur 409 en JSON-RPC (inchangé)", async () => {
    const e = new ConflictException("Carpool already registered at X", { type: "journey-already-exists" });
    const r = await call(rpc, () => Promise.reject(e), false);
    assertEquals(r.status, 409);
    assertEquals(JSON.parse(r.text), {
      jsonrpc: "2.0",
      id: 1,
      error: { code: -32509, message: "Conflict", data: "Carpool already registered at X" },
    });
    assertEquals(r.type?.startsWith("application/json"), true);
  });

  it("v3.5 : erreur 409 en problem+json", async () => {
    const e = new ConflictException("Carpool already registered at X", {
      type: "journey-already-exists",
      detail: "Ce trajet est déjà enregistré (reçu le X).",
    });
    const r = await call(rpc, () => Promise.reject(e), true);
    assertEquals(r.status, 409);
    assertEquals(r.type?.startsWith("application/problem+json"), true);
    assertEquals(JSON.parse(r.text), {
      type: "https://tech.covoiturage.beta.gouv.fr/problems/journey-already-exists",
      title: "Trajet déjà enregistré",
      status: 409,
      detail: "Ce trajet est déjà enregistré (reçu le X).",
    });
  });

  it("v3.5 : une route sans drapeaux rpcAnswer répond aussi en problem+json", async () => {
    const r = await call({}, () => Promise.reject(new InvalidParamsException(["/a: bad"])), true);
    assertEquals(r.status, 400);
    assertEquals(JSON.parse(r.text).errors, [{ field: "/a", message: "bad" }]);
  });

  it("v3.5 : erreur interne masquée", async () => {
    const r = await call(rpc, () => Promise.reject(new Error("secret")), true);
    assertEquals(r.status, 500);
    assertEquals(r.text.includes("secret"), false);
    assertEquals(JSON.parse(r.text).type, "about:blank");
  });

  it("v3.4 : erreur interne inchangée", async () => {
    const r = await call(rpc, () => Promise.reject(new Error("secret")), false);
    assertEquals(JSON.parse(r.text), {
      jsonrpc: "2.0",
      id: 1,
      error: { code: 500, data: "Error", message: "Internal Server Error" },
    });
  });
});

describe("privateRouteGuards", () => {
  const mw = (name: string) =>
    Object.assign((_req: Request, _res: Response, next: () => void) => next(), { tag: name });
  const tags = (list: unknown[]) => list.map((m) => (m as { tag: string }).tag);
  const guards = { preAuth: mw("preAuth"), auth: [mw("authGuard"), mw("requireUser")], limiter: mw("limiter") };

  it("IP limiter before authentication, route limiter after", () => {
    assertEquals(tags(privateRouteGuards(guards)), ["preAuth", "authGuard", "requireUser", "limiter"]);
  });

  it("an unauthenticated request is counted before the 401", async () => {
    const app = express();
    let seen = 0;
    const preAuth = (_req: Request, res: Response, next: () => void) => (++seen > 1 ? res.status(429).end() : next());
    const deny = (_req: Request, res: Response) => res.status(401).end();
    app.get("/", privateRouteGuards({ preAuth, auth: [deny], limiter: mw("limiter") }));
    const server = app.listen(0);
    await new Promise((resolve) => server.once("listening", resolve));
    const { port } = server.address() as { port: number };
    try {
      const codes = [];
      for (let i = 0; i < 2; i++) {
        const res = await fetch(`http://127.0.0.1:${port}/`);
        await res.body?.cancel();
        codes.push(res.status);
      }
      assertEquals(codes, [401, 429]);
    } finally {
      await new Promise((resolve) => server.close(resolve));
    }
  });
});
