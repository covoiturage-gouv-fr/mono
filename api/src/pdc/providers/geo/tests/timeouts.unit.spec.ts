import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { EtalabAPIGeoProvider } from "../providers/EtalabAPIGeoProvider.ts";
import { EtalabBaseAdresseNationaleProvider } from "../providers/EtalabBaseAdresseNationaleProvider.ts";
import { OSRMProvider } from "../providers/OSRMProvider.ts";

let server: Server;
let baseUrl: string;
const point = { lon: 2.35, lat: 48.85 };

async function assertTimesOut(call: () => Promise<unknown>) {
  const started = Date.now();
  const err = await assertRejects(call);
  assert.ok(Date.now() - started < 3000);
  assert.match(String((err as Error).name), /TimeoutError|AbortError/);
}

describe("fournisseurs géo, délai des appels sortants", () => {
  before(async () => {
    server = createServer(() => {/* ne répond jamais */});
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  after(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  it("EtalabAPIGeoProvider", async () => {
    class P extends EtalabAPIGeoProvider {
      protected override timeoutMs = 100;
      protected override domain = baseUrl;
    }
    await assertTimesOut(() => new P().positionToInsee(point));
    await assertTimesOut(() => new P().inseeToPosition("75056"));
  });

  it("EtalabBaseAdresseNationaleProvider", async () => {
    class P extends EtalabBaseAdresseNationaleProvider {
      protected override timeoutMs = 100;
      protected override domain = baseUrl;
    }
    await assertTimesOut(() => new P().literalToPosition("1 rue de Rivoli"));
    await assertTimesOut(() => new P().positionToInsee(point));
  });

  it("OSRMProvider", async () => {
    process.env.OSRM_URL = baseUrl;
    class P extends OSRMProvider {
      protected override timeoutMs = 100;
    }
    await assertTimesOut(() => new P().getRouteMeta(point, { lon: 2.4, lat: 48.9 }));
  });
});
