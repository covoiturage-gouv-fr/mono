import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { Request } from "dep:express";
import { enforceSessionAge } from "./sessionAge.ts";

const DAY = 24 * 3600 * 1000;
const NOW = 1_800_000_000_000;

function fakeReq(session: Record<string, unknown>) {
  const state = { destroyed: false };
  const req = {
    session: {
      ...session,
      destroy: (cb: () => void) => {
        state.destroyed = true;
        cb();
      },
    },
  } as unknown as Request;
  return { req, state };
}

describe("enforceSessionAge", () => {
  it("accepte une session récente", async () => {
    const { req, state } = fakeReq({ user: { _id: 1 }, logged_in_at: NOW - DAY + 1000 });
    await enforceSessionAge(req, DAY, NOW);
    assertEquals(state.destroyed, false);
  });

  it("détruit une session plus vieille que le plafond", async () => {
    const { req, state } = fakeReq({ user: { _id: 1 }, logged_in_at: NOW - DAY });
    await enforceSessionAge(req, DAY, NOW);
    assertEquals(state.destroyed, true);
  });

  it("détruit une session authentifiée sans heure de connexion", async () => {
    const { req, state } = fakeReq({ user: { _id: 1 } });
    await enforceSessionAge(req, DAY, NOW);
    assertEquals(state.destroyed, true);
  });

  it("laisse intacte la session de connexion en cours (sans utilisateur)", async () => {
    const { req, state } = fakeReq({ auth: { state: "s", nonce: "n" } });
    await enforceSessionAge(req, DAY, NOW);
    assertEquals(state.destroyed, false);
  });

  it("ignore une requête sans session", async () => {
    await enforceSessionAge({} as Request, DAY, NOW);
  });
});
