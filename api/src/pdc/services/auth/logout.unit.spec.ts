import assert from "node:assert/strict";
import type { AddressInfo } from "node:net";
import { after, before, describe, it } from "node:test";
import type { Server } from "node:http";
import express from "express";
import { logoutRoute } from "./logout.ts";

let server: Server;
let base: string;
let destroyed = 0;
const idTokens: unknown[] = [];

const provider = {
  getLogoutUrl: (idToken: unknown) => {
    idTokens.push(idToken);
    return Promise.resolve({ redirectUrl: new URL("https://idp.example/logout?state=s") });
  },
};

describe("logoutRoute", () => {
  before(async () => {
    const app = express();
    app.use((req, _res, next) => {
      // deno-lint-ignore no-explicit-any
      (req as any).session = {
        auth: { id_token: "tok" },
        destroy: (cb: (e?: Error) => void) => {
          destroyed++;
          cb();
        },
      };
      next();
    });
    app.post("/auth/logout", logoutRoute(provider as never, "pdc-session"));
    await new Promise<void>((resolve) => (server = app.listen(0, "127.0.0.1", resolve)));
    base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  after(() => new Promise((resolve) => server.close(resolve)));

  it("POST détruit la session, efface le cookie et renvoie l'URL de déconnexion", async () => {
    const res = await fetch(`${base}/auth/logout`, { method: "POST" });
    assert.equal(res.status, 200);
    assert.deepStrictEqual(await res.json(), { redirect_url: "https://idp.example/logout?state=s" });
    assert.equal(destroyed, 1);
    assert.deepStrictEqual(idTokens, ["tok"]);
    assert.match(res.headers.get("set-cookie") ?? "", /^pdc-session=;/);
  });

  it("GET n'est plus servi (404)", async () => {
    const res = await fetch(`${base}/auth/logout`);
    assert.equal(res.status, 404);
    assert.equal(destroyed, 1);
  });
});
