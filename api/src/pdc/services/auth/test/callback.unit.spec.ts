import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ConfigInterfaceResolver } from "@/ilos/common/index.ts";
import type { Request, Response } from "dep:express";
import { UserRepository } from "@/pdc/services/auth/providers/UserRepository.ts";
import { testCallbackRoute } from "./callback.ts";

function makeConfig(map: Map<string, string>): ConfigInterfaceResolver {
  return { get: (k: string) => (k === "test.accounts" ? () => map : undefined) } as unknown as ConfigInterfaceResolver;
}

type Captured = { status?: number; body?: unknown; regenerated: boolean; session: Record<string, unknown> };

function makeReqRes(body: Record<string, unknown>): { req: Request; res: Response; out: Captured } {
  const out: Captured = { regenerated: false, session: {} };
  const session = {
    regenerate(cb: (err?: Error) => void) {
      out.regenerated = true;
      cb();
    },
  } as Record<string, unknown>;
  out.session = session;
  const req = { body, session } as unknown as Request;
  const res = {
    status(s: number) {
      out.status = s;
      return this;
    },
    json(b: unknown) {
      out.body = b;
      return this;
    },
  } as unknown as Response;
  return { req, res, out };
}

describe("testCallbackRoute", () => {
  const accounts = new Map([["admin@x.test", "pw"], ["operator@x.test", "pw"], ["orphan@x.test", "pw"]]);

  // Utilisateur en base : le login de test rejoue le chargement réel (rôle, périmètres).
  const localUsers = new Map<string, Record<string, unknown>>([[
    "operator@x.test",
    {
      _id: 4,
      email: "operator@x.test",
      role: "operator.admin",
      operator_id: 1,
      territory_id: null,
      scopes: [{ operator_id: 1, label: "MaxiCovoit" }],
    },
  ]]);
  const userRepository = {
    authenticateByEmail: (email: string) => Promise.resolve(localUsers.get(email) ?? null),
  } as unknown as UserRepository;

  it("400 without credentials", async () => {
    const { req, res, out } = makeReqRes({});
    await testCallbackRoute(makeConfig(accounts), userRepository)(req, res, () => {});
    assert.deepStrictEqual(out.status, 400);
  });

  it("401 on wrong password, no session written", async () => {
    const { req, res, out } = makeReqRes({ email: "admin@x.test", password: "nope" });
    await testCallbackRoute(makeConfig(accounts), userRepository)(req, res, () => {});
    assert.deepStrictEqual(out.status, 401);
    assert.deepStrictEqual(out.regenerated, false);
    assert.deepStrictEqual(out.session.user, undefined);
  });

  it("401 on unknown email", async () => {
    const { req, res, out } = makeReqRes({ email: "ghost@x.test", password: "pw" });
    await testCallbackRoute(makeConfig(accounts), userRepository)(req, res, () => {});
    assert.deepStrictEqual(out.status, 401);
  });

  it("401 when the account is not in the database", async () => {
    const { req, res, out } = makeReqRes({ email: "orphan@x.test", password: "pw" });
    await testCallbackRoute(makeConfig(accounts), userRepository)(req, res, () => {});
    assert.deepStrictEqual(out.status, 401);
    assert.deepStrictEqual(out.regenerated, false);
  });

  it("regenerates session and writes the database user (scopes included)", async () => {
    const { req, res, out } = makeReqRes({ email: "operator@x.test", password: "pw" });
    await testCallbackRoute(makeConfig(accounts), userRepository)(req, res, () => {});
    assert.deepStrictEqual(out.status, undefined); // res.json without explicit status = 200
    assert.deepStrictEqual(out.regenerated, true);
    const user = out.session.user as { role: string; operator_id: number; scopes: unknown[]; permissions: string[] };
    assert.deepStrictEqual(user.role, "operator.admin");
    assert.deepStrictEqual(user.operator_id, 1);
    assert.deepStrictEqual(user.scopes.length, 1);
    assert.deepStrictEqual(user.permissions.includes("operator.user.list"), true);
  });

  it("records the login time in the session", async () => {
    const { req, res, out } = makeReqRes({ email: "operator@x.test", password: "pw" });
    const before = Date.now();
    await testCallbackRoute(makeConfig(accounts), userRepository)(req, res, () => {});
    const at = out.session.logged_in_at as number;
    assert.deepStrictEqual(at >= before && at <= Date.now(), true);
  });
});
