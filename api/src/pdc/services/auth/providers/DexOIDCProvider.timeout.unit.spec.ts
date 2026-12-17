import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { DexOIDCProvider } from "./DexOIDCProvider.ts";

let server: Server;
let baseUrl: string;

describe("DexOIDCProvider.getToken, délai", () => {
  before(async () => {
    server = createServer(() => {/* ne répond jamais */});
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  after(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  it("abandonne quand Dex ne répond pas dans le délai configuré", async () => {
    const config = {
      get: (k: string, fallback?: unknown) =>
        k === "dex.base_url" ? baseUrl : k === "dex.timeout_ms" ? 100 : k === "dex.client_id" ? "c" : fallback ?? "s",
    };
    // deno-lint-ignore no-explicit-any
    const provider = new DexOIDCProvider(config as any, {} as any, {} as any, {} as any);
    const started = Date.now();
    const err = await assertRejects(() => provider.getToken("a", "b"));
    assert.ok(Date.now() - started < 3000);
    assert.match(String((err as Error).name), /TimeoutError|AbortError/);
  });
});
