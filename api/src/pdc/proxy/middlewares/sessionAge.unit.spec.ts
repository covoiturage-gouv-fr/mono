import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import type { Request } from "dep:express";
import { enforceSessionAge } from "./sessionAge.ts";

const DAY = 24 * 3600 * 1000;
const NOW = 1_800_000_000_000;

function fakeReq(session: Record<string, unknown>) {
  const state = { destroyed: false };
  const req = {} as Record<string, unknown>;
  req.session = {
    ...session,
    regenerate: (cb: () => void) => {
      state.destroyed = true;
      req.session = { cookie: {}, regenerate: () => {} };
      cb();
    },
  };
  return { req: req as unknown as Request, state };
}

describe("enforceSessionAge", () => {
  it("accepte une session récente", async () => {
    const { req, state } = fakeReq({ user: { _id: 1 }, logged_in_at: NOW - DAY + 1000 });
    await enforceSessionAge(req, DAY, NOW);
    assert.deepStrictEqual(state.destroyed, false);
  });

  it("détruit une session plus vieille que le plafond", async () => {
    const { req, state } = fakeReq({ user: { _id: 1 }, logged_in_at: NOW - DAY });
    await enforceSessionAge(req, DAY, NOW);
    assert.deepStrictEqual(state.destroyed, true);
    assert.deepStrictEqual(req.session?.user, undefined);
  });

  it("détruit une session authentifiée sans heure de connexion", async () => {
    const { req, state } = fakeReq({ user: { _id: 1 } });
    await enforceSessionAge(req, DAY, NOW);
    assert.deepStrictEqual(state.destroyed, true);
    assert.deepStrictEqual(req.session?.user, undefined);
  });

  it("laisse intacte la session de connexion en cours (sans utilisateur)", async () => {
    const { req, state } = fakeReq({ auth: { state: "s", nonce: "n" } });
    await enforceSessionAge(req, DAY, NOW);
    assert.deepStrictEqual(state.destroyed, false);
  });

  it("ignore une requête sans session", async () => {
    await enforceSessionAge({} as Request, DAY, NOW);
  });
});
